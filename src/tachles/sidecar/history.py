"""Rebuild a task from final claims and their evidence, without executing work."""

from __future__ import annotations

from collections.abc import Mapping
from uuid import UUID

from pydantic import Field, FiniteFloat

from tachles.contract.subjects import AgentName, agent_recipient
from tachles.contract.team import Action
from tachles.contract.trace import TraceId
from tachles.sidecar.entries import (
    Admit,
    Change,
    Published,
    Record,
    Reserve,
    Retired,
    SendEntry,
    Unsent,
)
from tachles.sidecar.outcomes import Ended, Interrupted, Started, Unanswered
from tachles.sidecar.rights import Consumed
from tachles.sidecar.state import Task


def rostered(bindings: Mapping[AgentName, UUID], sender: str, subject: str) -> bool:
    recipient = agent_recipient(subject)
    return sender in bindings and recipient in bindings


class Opened(Record):
    trace_id: TraceId
    created: FiniteFloat = Field(strict=True)
    send: SendEntry
    roster: dict[AgentName, UUID] | None = None

    def create(self, task_id: UUID) -> Task:
        if self.send.start is None:
            raise ValueError("missing opening rules")
        task = self.send.start.create(task_id, self.trace_id, self.created)
        task.allow_returns = True
        if self.roster is not None:
            if not rostered(self.roster, self.send.step.sender, self.send.step.subject):
                raise ValueError("opening outside roster")
            task.declare(self.roster)
        self.send.apply(task)
        return task


type Event = (
    Started
    | Interrupted
    | Opened
    | Change
    | Published
    | Retired
    | Ended
    | Unanswered
    | Unsent
    | Consumed
)


def advance(task_id: UUID, prior: Task | None, event: Event) -> Task:
    """Apply one event to a copy of the prior task."""
    if isinstance(event, Opened):
        if prior is not None:
            raise ValueError("duplicate opening")
        return event.create(task_id)
    if prior is None or prior.id != task_id:
        raise ValueError("missing opening")
    if isinstance(event, SendEntry) and event.start:
        raise ValueError("unexpected opening rules")
    claim = event.admission if isinstance(event, Started) else event
    if prior.sealed and (
        isinstance(claim, (SendEntry, Admit))
        or (isinstance(claim, Reserve) and claim.record.action != Action.STOP)
    ):
        raise ValueError("new claim on sealed task")
    if isinstance(claim, Admit) and (
        claim.key in prior.active_turns
        or (claim.delivery.branch, claim.delivery.message_id) in prior.unanswered
    ):
        raise ValueError("already claimed turn")
    if prior.declared:
        if isinstance(event, SendEntry) and not rostered(
            prior.bindings, event.step.sender, event.step.subject
        ):
            raise ValueError("undeclared peer")
        if isinstance(event, Reserve) and event.record.action != Action.STOP:
            raise ValueError("fixed roster")
    task = prior.proposal()
    event.apply(task)
    return task
