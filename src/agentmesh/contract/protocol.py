"""The protocol between an agent's bridge and its sidecar.

Each frame is one JSON object on one line, ended by a newline (JSON Lines).
The bridge sends requests; the sidecar answers each with one reply that
carries the request's `id`. The `type` field selects the frame.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import Field, TypeAdapter

from agentmesh.contract.envelope import Envelope
from agentmesh.contract.wire import (
    WIRE_CONFIG,
    WIRE_VERSION,
    Count,
    UnknownFields,
    WireModel,
    decode,
    encode,
    exactly,
)

PROTOCOL_VERSION = WIRE_VERSION
# Newline included. Large enough for a delivery of the largest envelope.
MAX_FRAME_BYTES = 1024 * 1024
# Small enough that a failure always fits in a frame.
MAX_DETAIL_CHARS = 1000

FRAME_END = b"\n"

WaitTimeout = Annotated[float, Field(strict=True, ge=0, allow_inf_nan=False)]


class FailureCode(StrEnum):
    """Why the sidecar could not complete a request."""

    # The target is well formed and outside `can_talk_to`.
    SEND_REFUSED = "send_refused"
    # The frame, the target, or the payload breaks a rule.
    INVALID_REQUEST = "invalid_request"
    INTERNAL = "internal"
    STORAGE_REFUSED = "storage_refused"


WAIT_REQUIRES_IDLE = "Durable waits require an idle agent. Finish this turn and handle the reply in a later turn."
STORAGE_REFUSED = (
    "Storage refused the send. Core subscribers may already have received it."
)


class Frame(WireModel):
    """The base of every frame: the protocol version comes first."""

    v: int = exactly(PROTOCOL_VERSION)


class Outbound[Kind: str](Frame):
    """Ask the sidecar to send a message. The sidecar sets the sender."""

    type: Kind
    id: Count
    # An agent name or a subject; the sidecar applies the contract's rules.
    correlation_id: UUID
    target: str
    payload: str
    done: bool = False


class Send(Outbound[Literal["send"]]):
    type: Literal["send"] = "send"


class Reply(Outbound[Literal["reply"]]):
    type: Literal["reply"] = "reply"
    in_reply_to: UUID


class Wait(Frame):
    """Ask the sidecar for the next message, waiting up to `timeout` seconds."""

    type: Literal["wait"] = "wait"
    id: Count
    timeout: WaitTimeout


class SendReceipt(WireModel):
    """Identify the message and the request it belongs to."""

    message_id: UUID
    correlation_id: UUID


class Sent(Frame):
    """The sidecar published the message of a send."""

    type: Literal["sent"] = "sent"
    id: Count
    receipt: SendReceipt


class Delivery(Frame):
    """The answer to a wait: a message, or `None` when the timeout passed."""

    type: Literal["delivery"] = "delivery"
    id: Count
    message: Envelope | None


class Received(Envelope):
    """Broker attempt metadata stays outside the stored envelope."""

    delivery_attempt: Annotated[int, Field(ge=1)]
    in_reply_to: UUID | None


class DurableDelivery(Frame):
    type: Literal["durable_delivery"] = "durable_delivery"
    id: Count
    message: Received


class StorageRefused(Frame):
    type: Literal["storage_refused"] = "storage_refused"
    id: Count
    message_id: UUID


class Failure(Frame):
    """The sidecar could not complete a request."""

    type: Literal["failure"] = "failure"
    # `None` when the request could not be read.
    id: Count | None
    code: FailureCode
    detail: Annotated[str, Field(max_length=MAX_DETAIL_CHARS)]


type Request = Annotated[Send | Reply | Wait, Field(discriminator="type")]
type Response = Annotated[
    Sent | Delivery | DurableDelivery | StorageRefused | Failure,
    Field(discriminator="type"),
]

# A union has no model config of its own, so it is given the wire config.
_REQUEST = TypeAdapter(Request, config=WIRE_CONFIG)
_RESPONSE = TypeAdapter(Response, config=WIRE_CONFIG)


def encode_frame(frame: Frame) -> bytes:
    """Return `frame` as one line, newline included."""
    return encode(frame, MAX_FRAME_BYTES - len(FRAME_END)) + FRAME_END


def decode_request(
    data: bytes, unknown_fields: UnknownFields = UnknownFields.REJECT
) -> Request:
    """Read a request line from the bridge."""
    return decode(_REQUEST, data, MAX_FRAME_BYTES, unknown_fields)


def decode_response(
    data: bytes, unknown_fields: UnknownFields = UnknownFields.REJECT
) -> Response:
    """Read a reply line from the sidecar."""
    return decode(_RESPONSE, data, MAX_FRAME_BYTES, unknown_fields)


def wire_schema() -> dict[str, Any]:
    """Return the JSON Schema of the envelope and every frame, under `$defs`."""
    _, schema = TypeAdapter.json_schemas(
        [
            ("envelope", "serialization", TypeAdapter(Envelope)),
            ("request", "serialization", _REQUEST),
            ("response", "serialization", _RESPONSE),
        ]
    )
    return schema
