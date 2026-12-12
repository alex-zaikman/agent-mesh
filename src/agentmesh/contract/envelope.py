"""The message envelope: what one agent's message carries over the bus."""

from __future__ import annotations

from uuid import UUID, uuid7

from pydantic import BaseModel, Field, TypeAdapter, field_validator

from agentmesh.contract.conversation import Kind
from agentmesh.contract.subjects import CONCRETE_SUBJECT, NAME_TOKEN
from agentmesh.contract.wire import (
    Count,
    UnknownFields,
    WireModel,
    decode,
    encode,
)

# A NATS server accepts 1 MiB by default, headers included.
MAX_ENVELOPE_BYTES = 512 * 1024


def payload_text(payload: str | BaseModel) -> str:
    """Preserve plain text and encode models as JSON."""
    return payload.model_dump_json() if isinstance(payload, BaseModel) else payload


class Message[Branch](WireModel):
    """One message: who sent it, the subject it is for, and its text."""

    id: UUID = Field(default_factory=uuid7)
    correlation_id: UUID
    sender: str
    target: str
    payload: str
    # How many agent turns the chain of messages has passed through.
    hops: Count = 0
    task_id: UUID
    operation_id: UUID
    conversation_id: Branch
    in_reply_to: UUID | None
    kind: Kind
    done: bool

    @field_validator("sender")
    @classmethod
    def _sender_is_a_name(cls, sender: str) -> str:
        if NAME_TOKEN.fullmatch(sender) is None:
            raise ValueError("not a valid agent name")
        return sender

    @field_validator("target")
    @classmethod
    def _target_is_a_concrete_subject(cls, target: str) -> str:
        if CONCRETE_SUBJECT.fullmatch(target) is None:
            raise ValueError("not a subject of two or more names without wildcards")
        return target


class Envelope(Message[UUID | None]):
    """Carry a null branch until a logical recipient accepts the opener."""


_ENVELOPE = TypeAdapter(Envelope)


def encode_envelope(envelope: Envelope) -> bytes:
    """Return the bytes of `envelope`, the body of its NATS message."""
    return encode(envelope, MAX_ENVELOPE_BYTES)


def decode_envelope(
    data: bytes, unknown_fields: UnknownFields = UnknownFields.REJECT
) -> Envelope:
    """Read an envelope from the body of a NATS message."""
    return decode(_ENVELOPE, data, MAX_ENVELOPE_BYTES, unknown_fields)
