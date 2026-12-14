"""Provision and verify retained JetStream storage before admitting launches."""

from __future__ import annotations

import asyncio
import json
import logging
from base64 import urlsafe_b64encode
from collections import Counter
from uuid import UUID

from nats.errors import Error
from nats.js import JetStreamContext
from nats.js.api import (
    DiscardPolicy,
    ObjectInfo,
    RetentionPolicy,
    StorageType,
    StreamState,
)

from agentmesh.bus.client import Connection, _absent, _jetstream
from agentmesh.contract.errors import ContractError
from agentmesh.contract.storage import STATE_TIMEOUT, Bucket, Store
from agentmesh.contract.subjects import name_token

logger = logging.getLogger(__name__)
MAX_INVENTORY = 100_000


async def exists(connection: Connection, b: Bucket) -> bool:
    js = _jetstream(connection, STATE_TIMEOUT)
    if await _absent(js.stream_info(b.stream)):
        return False
    cfg = (await js.stream_info(b.stream)).config
    obj = b.kind == Store.OBJECT
    subjects = (
        {f"$O.{b.physical}.C.>", f"$O.{b.physical}.M.>"}
        if obj
        else {f"$KV.{b.physical}.>"}
    )
    if (
        set(cfg.subjects or ()) != subjects
        or cfg.storage != StorageType.FILE
        or cfg.retention != RetentionPolicy.LIMITS
        or cfg.discard != DiscardPolicy.NEW
        or cfg.max_bytes != b.quota
        or cfg.max_msgs != -1
        or cfg.max_msgs_per_subject != (-1 if obj else 1)
        or (cfg.max_age or 0) != b.ttl
        or cfg.subject_delete_marker_ttl
        or cfg.sources
        or cfg.mirror
        or cfg.republish
        or cfg.sealed
        or cfg.subject_transform
        or (not obj and (cfg.allow_direct or cfg.max_msg_size != _max_message(b)))
    ):
        raise ContractError("incompatible retained stream")
    return True


def _max_message(b: Bucket) -> int:
    # Conditional writes include the expected-sequence header.
    return b.limit + 512 if b.kind == Store.KV else -1


async def create(connection: Connection, b: Bucket) -> None:
    js = _jetstream(connection, STATE_TIMEOUT)
    if b.kind == Store.OBJECT:
        await js.create_object_store(
            bucket=b.physical, max_bytes=b.quota, storage=StorageType.FILE
        )
    else:
        await js.create_key_value(
            bucket=b.physical,
            history=1,
            max_bytes=b.quota,
            max_value_size=_max_message(b),
            ttl=b.ttl,
            direct=False,
            storage=StorageType.FILE,
        )
    if not await exists(connection, b):
        raise ContractError("bucket creation unconfirmed")


def _snapshot(state: StreamState) -> tuple[int, int, int]:
    return state.first_seq, state.last_seq, state.messages


async def _orphans(js: JetStreamContext, b: Bucket) -> set[str]:
    before = (await js.stream_info(b.stream)).state
    if before.lost or not 0 < before.messages <= MAX_INVENTORY:
        return set()
    chunks: Counter[str] = Counter()
    referenced: dict[str, int] = {}
    sub = await js.subscribe(
        f"$O.{b.physical}.>",
        stream=b.stream,
        headers_only=True,
        ordered_consumer=True,
        inactive_threshold=STATE_TIMEOUT,
    )
    try:
        last = 0
        for number in range(1, before.messages + 1):
            msg = await sub.next_msg(timeout=STATE_TIMEOUT)
            seq = msg.metadata.sequence
            if seq.consumer != number or seq.stream <= last:
                raise ValueError("incomplete inventory")
            last = seq.stream
            _, bucket, kind, identifier = msg.subject.split(".")
            if bucket != b.physical:
                raise ValueError("unexpected bucket")
            if kind == "C":
                chunks[name_token(identifier)] += 1
                continue
            record = await js.get_msg(b.stream, seq=last)
            info = ObjectInfo.from_response(json.loads(record.data or b""))
            encoded = urlsafe_b64encode(str(UUID(info.name)).encode()).decode()
            if (
                kind != "M"
                or info.bucket != b.physical
                or identifier != encoded
                or info.is_link()
                or info.deleted
                or info.chunks is None
                or info.nuid in referenced
            ):
                raise ValueError("unexpected metadata")
            referenced[name_token(info.nuid)] = info.chunks
    finally:
        await sub.unsubscribe()
    after = (await js.stream_info(b.stream)).state
    if after.lost or _snapshot(before) != _snapshot(after) or last != before.last_seq:
        return set()
    damaged = sum(chunks[k] != n for k, n in referenced.items())
    if damaged:
        logger.warning("Incomplete stored objects: %d", damaged)
        return set()
    return set(chunks).difference(referenced)


async def reconcile(connection: Connection, b: Bucket) -> None:
    js = _jetstream(connection, STATE_TIMEOUT)
    try:
        async with asyncio.timeout(STATE_TIMEOUT):
            groups = await _orphans(js, b)
    except Error, TimeoutError, ValueError, TypeError, KeyError:
        logger.warning("Object inventory incomplete, retaining all chunks")
        return
    for group in groups:
        await js.purge_stream(b.stream, subject=f"$O.{b.physical}.C.{group}")
