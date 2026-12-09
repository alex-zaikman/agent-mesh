"""Streams that store messages, and a publish that waits until one is stored."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum

from nats.js.api import DiscardPolicy, RetentionPolicy, StreamConfig

from agentmesh.bus.client import Connection, _call, _jetstream
from agentmesh.bus.errors import PayloadTooLarge, Rejected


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


async def publish(
    connection: Connection,
    subject: str,
    payload: bytes = b"",
    *,
    timeout: float,
) -> Stored:
    """Store `payload` on `subject` and return where the server put it.

    The reply is the proof the server stored the payload. It does not mean a
    consumer has read it.
    """
    # The library records the reply, then rejects an oversized payload and
    # leaves that reply for the life of the connection.
    if len(payload) > connection.max_payload:
        raise PayloadTooLarge
    stored = await _call(
        _jetstream(connection, timeout).publish(subject, payload, timeout=timeout)
    )
    return Stored(stream=stored.stream, sequence=stored.seq)
