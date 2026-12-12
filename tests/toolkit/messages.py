"""Builders for valid wire messages, and for their lines with fields broken.

Each builder returns a valid model, built through its constructor, with any
field replaced. A test states only what it changes.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid7

from agentmesh.contract.envelope import Envelope
from agentmesh.contract.protocol import (
    Delivery,
    Failure,
    FailureCode,
    Received,
    Send,
    SendReceipt,
    Sent,
    Wait,
)
from agentmesh.contract.subjects import agent_subject
from agentmesh.contract.wire import WireModel

SENDER = "coordinator"
RECEIVER = "worker-1"
PAYLOAD = "hello"
# A message id for tests that compare exact bytes.
KNOWN_ID = UUID("01a258c6-89b3-7527-854f-558b3f537cf6")

# Text a test puts in rejected input, to check that errors do not repeat it.
UNTRUSTED = "untrusted-input"

# A field value that `wire_line` leaves out.
REMOVED = object()


class Raw(bytes):
    """JSON text that `wire_line` writes as it is, for what `json` cannot."""


def an_envelope(**fields: Any) -> Envelope:
    """Return a valid envelope from `SENDER` to `RECEIVER`."""
    return Envelope(
        **{
            "correlation_id": KNOWN_ID,
            "sender": SENDER,
            "target": agent_subject(RECEIVER),
            "payload": PAYLOAD,
            **fields,
        }
    )


def redelivery() -> Received:
    return Received(
        **an_envelope().model_dump(), delivery_attempt=2, in_reply_to=uuid7()
    )


def a_send(**fields: Any) -> Send:
    """Return a valid send request to `RECEIVER`."""
    return Send(
        **{
            "id": 1,
            "target": RECEIVER,
            "payload": PAYLOAD,
            "correlation_id": KNOWN_ID,
            **fields,
        }
    )


def a_wait(**fields: Any) -> Wait:
    """Return a valid wait request with a finite timeout."""
    return Wait(**{"id": 1, "timeout": 30, **fields})


def a_sent(
    *, message_id: UUID | None = None, correlation_id: UUID = KNOWN_ID, **fields: Any
) -> Sent:
    """Return a valid sent reply."""
    return Sent(
        **{
            "id": 1,
            "receipt": SendReceipt(
                message_id=message_id or uuid7(), correlation_id=correlation_id
            ),
            **fields,
        }
    )


def a_delivery(**fields: Any) -> Delivery:
    """Return a valid delivery of an envelope."""
    return Delivery(**{"id": 1, "message": an_envelope(), **fields})


def a_failure(**fields: Any) -> Failure:
    """Return a valid failure of a refused send."""
    return Failure(
        **{
            "id": 1,
            "code": FailureCode.SEND_REFUSED,
            "detail": f"{SENDER!r} may not send to {agent_subject(RECEIVER)!r}",
            **fields,
        }
    )


def sized[M: WireModel](
    size: int, build: Callable[..., M], encode: Callable[[M], bytes]
) -> M:
    """Return a message from `build` that `encode` writes in exactly `size` bytes."""
    overhead = len(encode(build(payload="")))
    return build(payload="x" * (size - overhead))


def wire_line(message: WireModel, /, **changes: Any) -> bytes:
    """Return the JSON line of `message`, with fields replaced or `REMOVED`."""
    fields = {**json.loads(message.model_dump_json()), **changes}
    members = [
        json.dumps(name).encode() + b":" + _json(value)
        for name, value in fields.items()
        if value is not REMOVED
    ]
    return b"{" + b",".join(members) + b"}"


def padded(line: bytes, size: int) -> bytes:
    """Return `line` with trailing whitespace up to `size` bytes."""
    return line.ljust(size)


def _json(value: Any) -> bytes:
    if isinstance(value, Raw):
        return bytes(value)
    return json.dumps(value).encode()
