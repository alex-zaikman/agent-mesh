"""Streams that store messages, and a publish that waits until one is stored."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

from nats.js.api import (
    DiscardPolicy,
    Header,
    RetentionPolicy,
    StorageType,
    StreamConfig,
)

from agentmesh.bus.client import Connection, _absent, _call, _jetstream
from agentmesh.bus.errors import PayloadTooLarge, Rejected
from agentmesh.contract.subjects import MESH_STREAM, stream_subjects

REPLY_HEADER = "Agentmesh-In-Reply-To"


async def ensure_stream(
    connection: Connection, roots: Sequence[str], max_bytes: int, *, timeout: float
) -> None:
    """Keep pending work across reopens, including exhausted deliveries."""
    js = _jetstream(connection, timeout)
    config = StreamConfig(
        name=MESH_STREAM,
        subjects=stream_subjects(roots),
        storage=StorageType.FILE,
        retention=RetentionPolicy.INTEREST,
        discard=DiscardPolicy.NEW,
        max_bytes=max_bytes,
    )
    if await _absent(js.stream_info(MESH_STREAM)):
        await _call(js.add_stream(config))
    existing = (await _call(js.stream_info(MESH_STREAM))).config
    _require_compatible_stream(existing, config)
    if existing.max_bytes == max_bytes:
        return
    if existing.max_bytes is None or not 0 <= existing.max_bytes <= max_bytes:
        raise Rejected("cannot reduce stream_max_bytes")

    await _call(js.update_stream(existing.evolve(max_bytes=max_bytes)))
    live = (await _call(js.stream_info(MESH_STREAM))).config
    if live.max_bytes != max_bytes:
        raise Rejected("stream_max_bytes update unconfirmed")


def _require_compatible_stream(existing: StreamConfig, config: StreamConfig) -> None:
    if set(existing.subjects or ()) != set(config.subjects or ()):
        raise Rejected("durable_roots conflict with the existing stream")
    if (
        existing.retention != config.retention
        or existing.storage != config.storage
        or existing.discard != config.discard
        or _has_eviction_limits(existing)
    ):
        raise Rejected("incompatible stream retention")


def _has_eviction_limits(config: StreamConfig) -> bool:
    return (
        bool(config.max_age)
        or config.max_msgs != -1
        or config.max_msgs_per_subject != -1
    )


class Retention(StrEnum):
    """When a stored message leaves the stream."""

    LIMITS = "limits"
    WORK_QUEUE = "workqueue"


class Discard(StrEnum):
    """What a full stream does with the next publish."""

    OLD = "old"
    NEW = "new"


@dataclass(frozen=True)
class Stored:
    """Where the server stored one payload."""

    stream: str
    sequence: int


async def add_stream(
    connection: Connection,
    name: str,
    subjects: Sequence[str],
    *,
    retention: Retention | None = None,
    max_msgs: int | None = None,
    max_bytes: int | None = None,
    discard: Discard | None = None,
    timeout: float,
) -> None:
    """Create a stream named `name` that stores `subjects`.

    A limit or a policy is sent only when the caller passed one. The server
    then keeps its own default, which is limits retention and discard-old.
    """
    # A string is a sequence of characters, so list("jobs") would store each
    # letter. An empty list is how a source or a mirror is declared. This
    # client creates neither, and the server would capture `name` as the subject.
    if isinstance(subjects, str) or len(subjects) == 0:
        raise Rejected("a stream needs a subject")
    # None is left off the request, so the server keeps that field's default.
    config = StreamConfig(
        name=name,
        subjects=list(subjects),
        retention=None if retention is None else RetentionPolicy(retention),
        max_msgs=max_msgs,
        max_bytes=max_bytes,
        discard=None if discard is None else DiscardPolicy(discard),
    )
    await _call(_jetstream(connection, timeout).add_stream(config))


def publication_headers(
    message_id: str | None, in_reply_to: str | None
) -> dict[str, str]:
    headers: dict[str, str] = {}
    if message_id:
        headers[Header.MSG_ID.value] = message_id
    if in_reply_to:
        headers[REPLY_HEADER] = in_reply_to
    return headers


def header_size(headers: Mapping[str, str]) -> int:
    if not headers:
        return 0
    return len(b"NATS/1.0\r\n\r\n") + sum(
        len(f"{key}: {value}\r\n".encode()) for key, value in headers.items()
    )


async def publish(
    connection: Connection,
    subject: str,
    payload: bytes = b"",
    *,
    timeout: float,
    headers: Mapping[str, str] | None = None,
    message_id: str | None = None,
    in_reply_to: str | None = None,
) -> Stored:
    """Store `payload` on `subject` and return where the server put it.

    Interest streams can accept a publish without retaining it if no consumer matches.
    """
    # The library records the reply, then rejects an oversized payload and
    # leaves that reply for the life of the connection.
    if len(payload) > connection.max_payload:
        raise PayloadTooLarge
    combined = {**(headers or {}), **publication_headers(message_id, in_reply_to)}
    stored = await _call(
        _jetstream(connection, timeout).publish(
            subject, payload, timeout=timeout, headers=combined or None
        )
    )
    return Stored(stream=stored.stream, sequence=stored.seq)
