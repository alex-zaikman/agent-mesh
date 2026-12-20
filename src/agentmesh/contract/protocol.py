"""Define messages between an agent's bridge and its sidecar.

Each frame is one JSON object on one line, ended by a newline (JSON Lines).
The bridge sends requests; the sidecar answers each with one reply that
carries the request's `id`. The `type` field selects the frame.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Any, Literal, Self
from uuid import UUID

from pydantic import Field, TypeAdapter, model_validator

from agentmesh.contract.approval import Consent, Proposal
from agentmesh.contract.conversation import Actions, HeldGrant, MessageKind, Status
from agentmesh.contract.envelope import Envelope, Message
from agentmesh.contract.files import StateReply, StateRequest
from agentmesh.contract.team import (
    ARGUMENTS,
    Action,
    ListAgents,
    ManagementResult,
    Mutation,
    ReplaceAgent,
    SpawnAgent,
    StopAgent,
)
from agentmesh.contract.trace import TraceId
from agentmesh.contract.wire import (
    WIRE_CONFIG,
    Count,
    DeliveryAttempt,
    UnknownFields,
    WireModel,
    decode,
    encode,
)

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
WAIT_REPLY_REQUIRES_LIVE = "wait_reply requires a non-durable agent."
STORAGE_REFUSED = (
    "Storage refused the send. Core subscribers may already have received it."
)


class Delegation(WireModel):
    """Open a child conversation at the specified destination."""

    delegate_to: str


type SendAction = MessageKind | Delegation


class Send(WireModel):
    """Take one action on a delivered message."""

    type: Literal["send"] = "send"
    id: Count
    operation_id: UUID
    conversation_id: UUID
    in_reply_to: UUID
    action: SendAction
    payload: str


class Wait(WireModel):
    """Ask the sidecar for the next message, waiting up to `timeout` seconds."""

    type: Literal["wait"] = "wait"
    id: Count
    timeout: WaitTimeout


class WaitReply(WireModel):
    """Ask the sidecar for the reply whose `in_reply_to` matches, up to `timeout`."""

    type: Literal["wait_reply"] = "wait_reply"
    id: Count
    timeout: WaitTimeout
    in_reply_to: UUID


class Reason(StrEnum):
    PERMISSION = "permission"
    GRANT = "grant"
    UNKNOWN = "unknown"
    CONFLICT = "conflict"
    CLOSED = "closed"
    EXHAUSTED = "exhausted"
    WAITING = "waiting"
    KIND = "kind"
    HOPS = "hops"
    TURNS = "turns"
    EXPIRED = "expired"
    SELF = "self"


class Refused(WireModel):
    code: Reason
    used: float | None = None
    limit: float | None = None
    operation_id: UUID
    trace_id: TraceId
    conversation_id: UUID | None
    task_id: UUID | None
    actions: Actions = ()


class SendReceipt(WireModel):
    """Identify an accepted message and any immediate next actions."""

    message_id: UUID
    trace_id: TraceId
    operation_id: UUID
    task_id: UUID
    conversation_id: UUID | None
    status: Status
    actions: Actions = ()


class Sent(WireModel):
    """The sidecar published the message of a send."""

    type: Literal["sent"] = "sent"
    id: Count
    receipt: SendReceipt | Refused


class Received(Message[UUID]):
    """Project the branch and current rights for this recipient."""

    delivery_attempt: DeliveryAttempt
    actions: Actions
    status: Status
    grant: HeldGrant

    @property
    def message_id(self) -> UUID:
        """Expose the same parent reference as a handler delivery."""
        return self.id


class Delivery(WireModel):
    """Return the next message or a timeout."""

    type: Literal["delivery"] = "delivery"
    id: Count
    message: Received | None


class DurableDelivery(WireModel):
    type: Literal["durable_delivery"] = "durable_delivery"
    id: Count
    message: Received


class StorageRefused(WireModel):
    trace_id: TraceId
    type: Literal["storage_refused"] = "storage_refused"
    operation_id: UUID
    id: Count
    message_id: UUID


class Failure(WireModel):
    """The sidecar could not complete a request."""

    trace_id: TraceId | None = None

    type: Literal["failure"] = "failure"
    # `None` when the request could not be read.
    id: Count | None
    code: FailureCode
    detail: Annotated[str, Field(max_length=MAX_DETAIL_CHARS)]


class Ask(WireModel):
    type: Literal["ask"] = "ask"
    id: Count
    arguments: Proposal

    @property
    def operation_id(self) -> UUID:
        return self.arguments.operation_id


class Decided(WireModel):
    type: Literal["decided"] = "decided"
    id: Count
    trace_id: TraceId
    receipt: Consent


class Manage(WireModel):
    type: Literal["manage"] = "manage"
    id: Count
    action: Action
    arguments: SpawnAgent | StopAgent | ReplaceAgent | ListAgents

    @model_validator(mode="after")
    def check_action(self) -> Self:
        if (
            type(self.arguments) is not ARGUMENTS[self.action]
            or len(self.arguments.model_dump_json().encode()) > 32768
        ):
            raise ValueError("invalid management request")
        return self

    @property
    def operation_id(self) -> UUID | None:
        return (
            self.arguments.operation_id
            if isinstance(self.arguments, Mutation)
            else None
        )


class Managed(WireModel):
    type: Literal["managed"] = "managed"
    id: Count
    trace_id: TraceId
    receipt: ManagementResult


type Request = Annotated[
    Send | Wait | WaitReply | Manage | Ask | StateRequest, Field(discriminator="type")
]
type Response = Annotated[
    StateReply
    | Sent
    | Managed
    | Decided
    | Delivery
    | DurableDelivery
    | StorageRefused
    | Failure,
    Field(discriminator="type"),
]
type Frame = Request | Response

# A union has no model config of its own, so it is given the wire config.
_REQUEST = TypeAdapter(Request, config=WIRE_CONFIG)
_RESPONSE = TypeAdapter(Response, config=WIRE_CONFIG)


def encode_frame(frame: Frame) -> bytes:
    """Return `frame` as one line, newline included."""
    return encode_line(frame)


def encode_line(value: WireModel) -> bytes:
    """Bound a protocol or relay record, including its terminator."""
    return encode(value, MAX_FRAME_BYTES - len(FRAME_END)) + FRAME_END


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
