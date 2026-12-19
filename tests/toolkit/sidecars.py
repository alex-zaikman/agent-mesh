"""Run sidecars with broker grants and drive their Unix wire boundary."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import (
    AbstractAsyncContextManager,
    AbstractContextManager,
    asynccontextmanager,
    suppress,
)
from pathlib import Path
from socket import MSG_PEEK
from typing import Never
from uuid import uuid7

import pytest

from agentmesh.broker.directory import Credential, Directory
from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import Connection, connect
from agentmesh.bus.consumers import Delivery as BrokerDelivery
from agentmesh.contract import presets
from agentmesh.contract.conversation import Budget
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES, encode_envelope
from agentmesh.contract.protocol import (
    FRAME_END,
    MAX_FRAME_BYTES,
    Delivery,
    DurableDelivery,
    Failure,
    FailureCode,
    Received,
    Request,
    Response,
    SendReceipt,
    decode_response,
    encode_frame,
)
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.wire import UnknownFields
from agentmesh.logs.context import bind_trace
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.durable import _deliver
from agentmesh.sidecar.generation import RuntimeFactory
from agentmesh.sidecar.link import AgentLink, Settlement
from agentmesh.sidecar.notices import Notice
from agentmesh.sidecar.service import serve, serve_supervised
from agentmesh.sidecar.state import Incoming, Opening, Reserved, envelope_digest
from agentmesh.sidecar.supervisor import Supervisor
from agentmesh.sidecar.tasks import Tasks
from agentmesh.spawner.paths import socket_path
from tests.toolkit.messages import a_failure, a_wait
from tests.toolkit.processes import HUNG_TEST_GUARD, pause_stream_reads
from tests.toolkit.supervision import Work


@asynccontextmanager
async def pooled_attempt(
    bus: Connection,
    tasks: Tasks,
    worker: SpawnContract,
    delivery: BrokerDelivery,
    settings: SidecarSettings,
) -> AsyncGenerator[Received | None]:
    """Hold an admitted worker until failure while other pulls reach the pool."""
    if not worker.queue_group:
        raise ValueError("pooled delivery requires a queue group")
    link = AgentLink(
        worker,
        bus,
        UnknownFields.REJECT,
        tasks=tasks,
        capacity=1,
        can_dispatch=lambda: True,
        io_timeout=HUNG_TEST_GUARD,
    )
    link.notify()
    link.changed.clear()
    async with asyncio.TaskGroup() as group:
        group.create_task(
            _deliver(
                worker.queue_group,
                delivery,
                link,
                settings,
                lambda notice: pytest.fail(str(notice)),
            )
        )
        await link.changed.wait()
        message = await link.claim(lambda: True, wake=True)
        try:
            yield message
        finally:
            if message:
                link.settle(Settlement.RETRY)


def large_delivery(subject: str) -> Work:
    """Build a delivery large enough to stall a paused Unix reader."""
    return Work(subject, "x" * (MAX_ENVELOPE_BYTES - 1024))


def pending_failure(request_id: int) -> Failure:
    return a_failure(
        id=request_id,
        code=FailureCode.INVALID_REQUEST,
        detail="a wait is already pending",
    )


class Sidecars:
    """Issue contract-derived credentials on the test's real server."""

    def __init__(self, server: RunningServer, tasks: Tasks) -> None:
        self.tasks = tasks
        self._server = server
        self._directory = Directory(server)

    async def _issue(self, contract: SpawnContract) -> Credential:
        return await self._directory.issue(contract, wait=HUNG_TEST_GUARD)

    @asynccontextmanager
    async def serve(self, contract: SpawnContract) -> AsyncGenerator[Path]:
        """Run one sidecar and yield its socket path when ready."""
        credential = await self._issue(contract)
        with socket_path() as path:
            async with serve(
                contract,
                path,
                self._server.url,
                tasks=self.tasks,
                user=credential.user,
                password=credential.password,
                inbox_prefix=credential.inbox_prefix,
            ):
                yield path

    @asynccontextmanager
    async def supervise(
        self,
        contract: SpawnContract,
        path: Path,
        factory: RuntimeFactory,
        *,
        on_notice: Callable[[Notice], None] | None = None,
    ) -> AsyncGenerator[Supervisor]:
        """Run a supervised sidecar with contract-derived grants."""
        credential = await self._issue(contract)
        async with serve_supervised(
            contract,
            path,
            self._server.url,
            factory,
            tasks=self.tasks,
            on_notice=on_notice,
            user=credential.user,
            password=credential.password,
            inbox_prefix=credential.inbox_prefix,
        ) as control:
            yield control

    async def observer(
        self, *, publish: tuple[str, ...], subscribe: tuple[str, ...] = ()
    ) -> AbstractAsyncContextManager[Connection]:
        """Prepare a broker participant with only the test's needed grants."""
        contract = SpawnContract("observer", can_talk_to=publish, listen_to=subscribe)
        return self._observer(contract, await self._issue(contract))

    @asynccontextmanager
    async def _observer(
        self, contract: SpawnContract, credential: Credential
    ) -> AsyncGenerator[Connection]:
        async with connect(
            self._server.url,
            user=credential.user,
            password=credential.password,
            inbox_prefix=credential.inbox_prefix,
        ) as bus:
            link = AgentLink(
                contract,
                bus,
                UnknownFields.REJECT,
                tasks=self.tasks,
                capacity=1,
                can_dispatch=lambda: True,
                io_timeout=HUNG_TEST_GUARD,
            )
            with self.tasks.register(contract.name, link.send):
                yield bus

    async def publish(self, *messages: Work) -> None:
        for item in messages:
            with bind_trace(item.trace_id):
                receipt = await self.tasks.start_task(
                    "observer",
                    item.target,
                    item.payload,
                    conversation=presets.notification(),
                )
                if not isinstance(receipt, SendReceipt):
                    raise TypeError(f"observer publication refused: {receipt.code}")
                item.receipt = receipt


class WirePeer:
    """Read and write the real sidecar's Unix wire protocol."""

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.reader = reader
        self.writer = writer

    async def send(self, *requests: Request) -> None:
        """Submit frames in request order."""
        await self.raw(b"".join(map(encode_frame, requests)))

    async def start_wait(self, timeout: float | None = None) -> None:
        """Confirm intake by observing rejection of a concurrent wait."""
        await self.send(
            (a_wait() if timeout is None else a_wait(timeout=timeout)), a_wait(id=2)
        )
        if await self.reply() != pending_failure(2):
            raise RuntimeError("sidecar did not reject the concurrent wait")

    async def raw(self, data: bytes) -> None:
        """Submit bytes without validation."""
        self.writer.write(data)
        await self.writer.drain()

    async def reply(self) -> Response:
        """Read and validate one complete response."""
        return decode_response(await self.reader.readuntil(FRAME_END))

    async def delivery(self) -> Received:
        response = await self.reply()
        if not isinstance(response, (Delivery, DurableDelivery)):
            raise TypeError(f"expected delivery, got {response.type}")
        if response.message is None:
            raise ValueError("empty delivery")
        return response.message

    def has_eof(self) -> bool:
        """Observe closure without waiting for the asyncio reader callback."""
        socket = self.writer.get_extra_info("socket")
        with socket.dup() as peer:
            peer.setblocking(False)
            try:
                return peer.recv(1, MSG_PEEK) == b""
            except BlockingIOError:
                return False

    def pause_reads(self) -> AbstractContextManager[asyncio.Event]:
        """Pause incoming reads and observe the first unread bytes."""
        socket = self.writer.get_extra_info("socket")
        transport = self.writer.transport
        if not isinstance(transport, asyncio.ReadTransport):
            raise TypeError("peer requires a readable transport")
        return pause_stream_reads(transport, socket.fileno())


@asynccontextmanager
async def wire_peer(path: Path) -> AsyncGenerator[WirePeer]:
    """Connect a raw Unix peer and release its link on exit."""
    reader, writer = await asyncio.open_unix_connection(path, limit=MAX_FRAME_BYTES)
    try:
        yield WirePeer(reader, writer)
    finally:
        writer.transport.abort()
        with suppress(OSError):
            await writer.wait_closed()


async def unused_publisher(request: Opening) -> Never:
    pytest.fail("no outbound publication expected")


async def opening_delivery(
    owner: Tasks, worker: SpawnContract, profile: str | None = None
) -> Incoming:
    """Reserve an opening and deliver its exact bytes."""
    sender = SpawnContract("other", can_talk_to=(worker.name,))
    request = Opening(
        credential_profile=profile,
        requester=sender.name,
        target=worker.name,
        payload="input",
        operation_id=uuid7(),
        budget=Budget(),
        conversation=presets.request_reply(),
        delegates={},
    )
    reserved = await owner.reserve(request, sender, lambda: True)
    if not isinstance(reserved, Reserved):
        raise TypeError("opening reservation failed")
    message = reserved.envelope
    return Incoming(envelope=message, digest=envelope_digest(encode_envelope(message)))


async def admitted_request(owner: Tasks, worker: SpawnContract) -> Received:
    """Admit a request before exercising the single-connection broker peer."""
    item = await opening_delivery(owner, worker)
    parent = await owner.admit(item, worker, lambda: True, wake=False)
    if not isinstance(parent, Received):
        raise TypeError("opening admission failed")
    return parent
