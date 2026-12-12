"""Metadata that cooperating runtimes share with the mesh."""

from uuid import UUID

from pydantic import BaseModel, ConfigDict, PositiveInt

DELIVERY_ENV = "AGENTMESH_DELIVERY"
WAKE_DELIVERY_FIELD = "delivery"


class DeliveryContext(BaseModel):
    """A redelivery may follow a successful external effect."""

    model_config = ConfigDict(frozen=True)
    message_id: UUID
    sender: str
    delivery_attempt: PositiveInt
    in_reply_to: UUID | None


WAKE_CORRELATION_FIELD = "correlation_id"
CORRELATION_ENV = "AGENTMESH_CORRELATION_ID"
