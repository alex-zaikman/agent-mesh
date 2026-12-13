"""Metadata that cooperating runtimes share with the mesh."""

from __future__ import annotations

from uuid import UUID

from pydantic import BaseModel, ConfigDict

from agentmesh.contract.conversation import Actions, MessageKind, Status
from agentmesh.contract.subjects import AgentName
from agentmesh.contract.wire import Count, DeliveryAttempt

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


WAKE_CORRELATION_FIELD = "correlation_id"
CORRELATION_ENV = "AGENTMESH_CORRELATION_ID"
