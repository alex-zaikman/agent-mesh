"""Live relay protocol. Host identity is authenticated by the directional subject."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import Field, TypeAdapter

from tachles.contract.approval import Proposal, Verdict
from tachles.contract.protocol import MAX_FRAME_BYTES, Received, Send, Sent
from tachles.contract.subjects import AgentName
from tachles.contract.trace import DeliveryContext
from tachles.contract.wire import (
    Count,
    DeliveryAttempt,
    UnknownFields,
    WireModel,
    decode,
)

MAX_CALLS = 32


class Binding(WireModel):
    owner: str
    name: AgentName
    requester: AgentName


class Challenge(WireModel):
    nonce: UUID
    active: tuple[Count, ...] = Field(default=(), strict=False, max_length=MAX_CALLS)


class Echo(WireModel):
    answer: UUID


class Assignment(WireModel):
    proxy: UUID
    task: UUID
    branch: UUID
    message: UUID
    attempt: DeliveryAttempt

    @classmethod
    def for_wake(cls, proxy: UUID, wake: Received | DeliveryContext) -> Assignment:
        return cls(
            proxy=proxy,
            task=wake.task_id,
            branch=wake.conversation_id,
            message=wake.message_id,
            attempt=wake.delivery_attempt,
        )


class Wake(WireModel):
    assignment: Assignment
    wake: Received


class Grant(WireModel):
    assignment: Assignment


class Reply(WireModel):
    assignment: Assignment
    send: Send


class ReplyReceipt(WireModel):
    assignment: Assignment
    operation: UUID


class ConsentRequest(WireModel):
    assignment: Assignment
    proposal: Proposal
    native: bool
    confirm: Verdict | None = None


class Evidence(WireModel):
    session: UUID
    worker: UUID
    assignment: Assignment
    operation: UUID


class Effect(StrEnum):
    CREATED = "created"
    DECLINED = "declined"
    UNKNOWN = "unknown"


class Outcome(WireModel):
    evidence: Evidence
    received: bool
    effect: Effect | None


class Result(WireModel):
    ok: bool
    seconds: float = Field(default=0, ge=0)
    retention: float = Field(default=0, ge=0)
    decision: Verdict | None = None
    sent: Sent | None = None
    outcome: Outcome | None = None


class Cancel(WireModel):
    cancel: Count


class Goodbye(WireModel):
    close: Literal[True] = True


type Request = Wake | Grant | Reply | ReplyReceipt | ConsentRequest | Evidence | Outcome
type Body = Challenge | Echo | Request | Result | Cancel | Goodbye


class Packet(WireModel):
    version: Literal[1] = 1
    lease: float = Field(gt=0)
    worker: bool
    source: AgentName
    destination: AgentName
    binding: Binding
    generation: UUID
    peer: UUID | None
    index: Count
    body: Body


_PACKET = TypeAdapter(Packet)


def packet(data: bytes) -> Packet:
    return decode(_PACKET, data, MAX_FRAME_BYTES, UnknownFields.REJECT)
