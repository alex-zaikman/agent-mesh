"""State-enabled native peers and a real MCP command over their private socket."""

from __future__ import annotations

import asyncio
import io
import json
import threading
from base64 import urlsafe_b64encode
from collections.abc import AsyncGenerator, Coroutine
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

from mcp import Client
from mcp.client.stdio import StdioServerParameters
from nats.js.kv import KeyValue

from agentmesh.bridge.storage import StateClient
from agentmesh.contract.files import Lease, Result, StateReply, StateRequest
from agentmesh.contract.protocol import Request
from agentmesh.contract.storage import (
    BLOCK_BYTES,
    STATE_OPTION,
    Access,
    Bucket,
    Op,
    StateGrant,
    Store,
    tools,
)
from agentmesh.contract.trace import TRACE_ID_FIELD, parse_trace_id
from agentmesh.sidecar.storage import reply
from agentmesh.spawner import Mesh
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.mcpprocess import shim_parameters
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import issued_connection

QUOTA = 16 << 20
BUCKETS = (
    Bucket("data", Store.KV, QUOTA),
    Bucket("locks", Store.LEASE, QUOTA, ttl=10),
    Bucket("files", Store.OBJECT, QUOTA, limit=QUOTA),
)
GRANTS = (
    StateGrant("data", frozenset({Access.READ, Access.WRITE, Access.WATCH})),
    StateGrant("locks", frozenset({Access.LEASE})),
    StateGrant("files", frozenset({Access.UPLOAD, Access.DOWNLOAD})),
)


def state_reply(request: Request, result: Result) -> StateReply:
    if not isinstance(request, StateRequest):
        raise TypeError("expected a state request")
    return reply(request, result)


def shim(path: Path, grants: tuple[StateGrant, ...] = GRANTS) -> StdioServerParameters:
    params = shim_parameters(path)
    params.args.extend((STATE_OPTION, json.dumps(tools(grants))))
    return params


async def client(
    mesh: Mesh,
    name: str,
    grants: tuple[StateGrant, ...] = GRANTS,
    *,
    durable: bool = False,
) -> StateClient:
    peer = Participant()
    await peer.spawn(mesh, name, durable=durable, state=grants)
    return StateClient(peer.path)


async def call(mcp: Client, op: Op, **arguments: Any) -> Result:
    response = await mcp.call_tool(op, arguments)
    if response.is_error or response.structured_content is None:
        raise RuntimeError(f"{op} returned no state result: {response.content}")
    fields = dict(response.structured_content)
    parse_trace_id(fields.pop(TRACE_ID_FIELD))
    return Result.model_validate_json(json.dumps(fields))


async def refused_publish(mesh: Mesh, name: str, subject: str) -> None:
    server = mesh._server
    async with issued_connection(mesh, name) as connection:
        start = server.log.mark()
        await connection.publish(subject)
        await connection.flush()
        line = await server.log.until(start, ("Publish Violation",), HUNG_TEST_GUARD)
        if not line or subject not in line:
            raise RuntimeError(f"missing publish violation for {subject}")


async def observe_expiry(mesh: Mesh) -> None:
    async with (
        mesh._backends["locks"].open() as store,
        asyncio.timeout(HUNG_TEST_GUARD),
    ):
        while (await store.js.stream_info(store.bucket.stream)).state.messages:
            await asyncio.sleep(0)


def _inconsistent_record(name: str, bucket: str) -> bytes:
    return json.dumps(
        {
            "name": name,
            "bucket": bucket,
            "nuid": "absent",
            "size": 123,
            "chunks": 0,
            "options": {"max_chunk_size": BLOCK_BYTES},
        }
    ).encode()


async def strand_chunks(mesh: Mesh, *, damage: bytes | None = None) -> int:
    """Leave an uncommitted upload beside the existing valid files."""
    async with mesh._backends["files"].open() as store:
        prefix = f"$O.{store.bucket.physical}"
        await store.js.publish(f"{prefix}.C.incomplete", b"unreferenced")
        if damage is not None:
            name = str(uuid4())
            identifier = urlsafe_b64encode(name.encode()).decode()
            if damage == b"inconsistent":
                damage = _inconsistent_record(name, store.bucket.physical)
            await store.js.publish(f"{prefix}.M.{identifier}", damage)
        return (await store.js.stream_info(store.bucket.stream)).state.messages


async def retained_messages(mesh: Mesh) -> int:
    async with mesh._backends["files"].open() as store:
        return (await store.js.stream_info(store.bucket.stream)).state.messages


async def _write_updates(kv: KeyValue, watcher: KeyValue.KeyWatcher) -> tuple[int, int]:
    block = b"x" * BLOCK_BYTES
    received = 0
    revision = 0
    for _ in range(32):
        revision = await kv.put("job", block)
        entry = await watcher.updates()
        if not isinstance(entry, KeyValue.Entry) or entry.value is None:
            raise ValueError("expected a job value from the ordered consumer")
        received += len(entry.value)
    return received, revision


async def reset_consumer(mesh: Mesh) -> tuple[int, int]:
    """Trigger the pinned ordered consumer's reset while reading real broker data."""
    async with mesh._backends["data"].open() as store, asyncio.timeout(HUNG_TEST_GUARD):
        kv = await store.js.key_value(store.bucket.physical)
        watcher = await kv.watch("job")
        try:
            await watcher.updates()
            before, revision = await _write_updates(kv, watcher)
            subscription = watcher._sub
            if subscription is None:
                raise RuntimeError("watcher has no subscription")
            # nats-py exposes no public ordered-consumer reset trigger.
            await subscription._sub._jsi.reset_ordered_consumer(revision + 1)
            while (
                await subscription.consumer_info()
            ).config.opt_start_seq != revision + 1:
                await asyncio.sleep(0)
            after, _ = await _write_updates(kv, watcher)
            latest = (await kv.get("job")).revision
            if latest is None:
                raise ValueError("missing job revision")
            return before + after, latest
        finally:
            await watcher.stop()


@asynccontextmanager
async def expire_during_conflict(
    mesh: Mesh, relay: BrokerRelay, operation: Coroutine[Any, Any, Lease]
) -> AsyncGenerator[asyncio.Task[Lease]]:
    """Delay nats-py's conflict lookup until the broker has expired the key."""
    relay.hold_request = f"$JS.API.STREAM.MSG.GET.{BUCKETS[1].stream}".encode()
    relay.release.clear()
    contender = asyncio.create_task(operation)
    try:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            await relay.held.wait()
            await observe_expiry(mesh)
            relay.release.set()
            yield contender
    finally:
        relay.release.set()
        contender.cancel()
        await asyncio.gather(contender, return_exceptions=True)


class PausedSource(io.BytesIO):
    """Hold a seekable upload mid-measurement until the test releases it."""

    def __init__(self) -> None:
        super().__init__(b"pending")
        self.loop = asyncio.get_running_loop()
        self.started = asyncio.Event()
        self.resume = threading.Event()

    def read(self, size: int | None = -1, /) -> bytes:
        self.loop.call_soon_threadsafe(self.started.set)
        if not self.resume.wait(HUNG_TEST_GUARD):
            raise TimeoutError
        return super().read(size)
