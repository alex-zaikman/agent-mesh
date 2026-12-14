"""Provision and verify retained JetStream storage before admitting launches."""

from __future__ import annotations

import asyncio
import json
import logging
from base64 import b64decode, urlsafe_b64encode
from collections import Counter
from dataclasses import dataclass, field
from hashlib import sha256
from uuid import UUID

from nats.errors import Error
from nats.js import JetStreamContext
from nats.js.api import (
    DiscardPolicy,
    ObjectInfo,
    RetentionPolicy,
    StorageType,
    StreamConfig,
    StreamState,
)

from agentmesh.bus.client import Connection, _absent, _jetstream
from agentmesh.bus.storage import DIGEST_PREFIX, object_digest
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
    if not _compatible(cfg, b) or not _isolated(cfg):
        raise ContractError("incompatible retained stream")
    return True


def _compatible(cfg: StreamConfig, bucket: Bucket) -> bool:
    obj = bucket.kind == Store.OBJECT
    name = bucket.physical
    subjects = {f"$O.{name}.C.>", f"$O.{name}.M.>"} if obj else {f"$KV.{name}.>"}
    if not obj and (cfg.allow_direct or cfg.max_msg_size != _max_message(bucket)):
        return False
    return (
        set(cfg.subjects or ()) == subjects
        and cfg.storage == StorageType.FILE
        and cfg.retention == RetentionPolicy.LIMITS
        and cfg.discard == DiscardPolicy.NEW
        and cfg.max_bytes == bucket.quota
        and cfg.max_msgs == -1
        and cfg.max_msgs_per_subject == (-1 if obj else 1)
        and (cfg.max_age or 0) == bucket.ttl
        and not cfg.subject_delete_marker_ttl
    )


def _isolated(cfg: StreamConfig) -> bool:
    return not (
        cfg.sources
        or cfg.mirror
        or cfg.republish
        or cfg.sealed
        or cfg.subject_transform
    )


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


def _metadata(data: bytes) -> ObjectInfo:
    record = json.loads(data)
    if not isinstance(record, dict) or not isinstance(record.get("name"), str):
        raise TypeError("invalid object record")
    options = record.get("options")
    if not isinstance(options, dict) or options.get("link") is not None:
        raise ValueError("invalid object options")
    info = ObjectInfo.from_response(record)
    _check_layout(info, options.get("max_chunk_size"))
    return info


def _check_layout(info: ObjectInfo, block: object) -> None:
    if (
        type(block) is not int
        or block <= 0
        or type(info.size) is not int
        or info.size < 0
    ):
        raise ValueError("invalid object size")
    if type(info.chunks) is not int or info.chunks != (info.size + block - 1) // block:
        raise ValueError("invalid chunk count")
    if not isinstance(info.digest, str) or not info.digest.startswith(DIGEST_PREFIX):
        raise ValueError("invalid digest")
    digest = b64decode(
        info.digest.removeprefix(DIGEST_PREFIX), altchars=b"-_", validate=True
    )
    if len(digest) != sha256().digest_size or info.digest != object_digest(digest):
        raise ValueError("invalid digest")


@dataclass
class _Inventory:
    chunks: Counter[str] = field(default_factory=Counter)
    referenced: dict[str, int] = field(default_factory=dict)
    last: int = 0

    async def record(self, js: JetStreamContext, bucket: Bucket, subject: str) -> None:
        _, name, kind, identifier = subject.split(".")
        if name != bucket.physical:
            raise ValueError("unexpected bucket")
        if kind == "C":
            self.chunks[name_token(identifier)] += 1
            return
        if kind != "M":
            raise ValueError("unexpected metadata")
        record = await js.get_msg(bucket.stream, seq=self.last)
        info = _metadata(record.data or b"")
        self._reference(bucket, identifier, info)

    def _reference(self, bucket: Bucket, identifier: str, info: ObjectInfo) -> None:
        canonical = str(UUID(info.name))
        encoded = urlsafe_b64encode(canonical.encode()).decode()
        if (
            info.bucket != bucket.physical
            or identifier != encoded
            or info.name != canonical
            or info.deleted
            or info.chunks is None
            or info.nuid in self.referenced
        ):
            raise ValueError("unexpected metadata")
        self.referenced[name_token(info.nuid)] = info.chunks

    def orphans(self) -> set[str]:
        damaged = sum(self.chunks[k] != n for k, n in self.referenced.items())
        if damaged:
            logger.warning("Incomplete stored objects: %d", damaged)
            return set()
        return set(self.chunks).difference(self.referenced)


async def _scan(js: JetStreamContext, bucket: Bucket, count: int) -> _Inventory:
    inventory = _Inventory()
    sub = await js.subscribe(
        f"$O.{bucket.physical}.>",
        stream=bucket.stream,
        headers_only=True,
        ordered_consumer=True,
        inactive_threshold=STATE_TIMEOUT,
    )
    try:
        for number in range(1, count + 1):
            msg = await sub.next_msg(timeout=STATE_TIMEOUT)
            seq = msg.metadata.sequence
            if seq.consumer != number or seq.stream <= inventory.last:
                raise ValueError("incomplete inventory")
            inventory.last = seq.stream
            await inventory.record(js, bucket, msg.subject)
    finally:
        await sub.unsubscribe()
    return inventory


async def _orphans(js: JetStreamContext, bucket: Bucket) -> set[str]:
    before = (await js.stream_info(bucket.stream)).state
    if before.lost or not 0 < before.messages <= MAX_INVENTORY:
        return set()
    inventory = await _scan(js, bucket, before.messages)
    after = (await js.stream_info(bucket.stream)).state
    if (
        after.lost
        or _snapshot(before) != _snapshot(after)
        or inventory.last != before.last_seq
    ):
        return set()
    return inventory.orphans()


async def reconcile(connection: Connection, b: Bucket) -> None:
    js = _jetstream(connection, STATE_TIMEOUT)
    try:
        async with asyncio.timeout(STATE_TIMEOUT):
            groups = await _orphans(js, b)
    except Error, TimeoutError, ValueError, TypeError, KeyError, RecursionError:
        logger.warning("Object inventory incomplete, retaining all chunks")
        return
    for group in groups:
        await js.purge_stream(b.stream, subject=f"$O.{b.physical}.C.{group}")
