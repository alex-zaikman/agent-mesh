"""Metadata that cooperating runtimes share with the mesh."""

from __future__ import annotations

from secrets import token_bytes
from typing import Annotated
from uuid import UUID

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    PlainSerializer,
    WithJsonSchema,
)

from agentmesh.contract.conversation import Actions, HeldGrant, MessageKind, Status
from agentmesh.contract.subjects import AgentName
from agentmesh.contract.wire import Count, DeliveryAttempt


def parse_trace_id(value: object) -> UUID:
    if isinstance(value, str) and len(value) == 32:
        parsed = UUID(hex=value)
        if parsed.hex == value:
            value = parsed
    if not isinstance(value, UUID) or not value.int:
        raise ValueError("expected a nonzero 32-digit lowercase trace ID")
    return value


def new_trace_id() -> UUID:
    while True:
        value = UUID(bytes=token_bytes(16))
        if value.int:
            return value


TraceId = Annotated[
    UUID,
    BeforeValidator(parse_trace_id),
    WithJsonSchema(
        {
            "type": "string",
            "pattern": "^[0-9a-f]{32}$",
            "not": {"const": UUID(int=0).hex},
        },
        mode="serialization",
    ),
    PlainSerializer(lambda value: value.hex, return_type=str, when_used="json"),
]
TRACEPARENT = "traceparent"
TRACESTATE = "tracestate"
TRACEPARENT_ENV = TRACEPARENT.upper()
TRACESTATE_ENV = TRACESTATE.upper()
DELIVERY_ENV = "AGENTMESH_DELIVERY"
WAKE_DELIVERY_FIELD = "delivery"


class MessageRef(BaseModel):
    """Identify a delivery within its conversation, including a fan-out branch."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    message_id: UUID
    conversation_id: UUID


class DeliveryContext(MessageRef):
    """A redelivery may follow a successful external effect."""

    task_id: UUID
    operation_id: UUID
    kind: MessageKind
    hops: Count
    status: Status
    actions: Actions
    sender: AgentName
    delivery_attempt: DeliveryAttempt
    in_reply_to: UUID | None
    grant: HeldGrant


TRACE_ID_FIELD = "trace_id"
TRACE_ENV = "AGENTMESH_TRACE_ID"

BOUND_TRACE_KEY = "agentmesh.bound_trace"
FALLBACK_KEY = "agentmesh.fallback"
