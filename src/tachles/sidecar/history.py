"""Rebuild a task from final claims and their evidence, without executing work."""

from __future__ import annotations

from uuid import UUID

from pydantic import Field, FiniteFloat

from tachles.contract.team import Action
from tachles.contract.trace import TraceId
from tachles.sidecar.entries import (
    Admit,
    Change,
    Fact,
    Record,
    Reserve,
    SendEntry,
    Unsent,
)
from tachles.sidecar.state import Task


class Opened(Record):
    trace_id: TraceId
    created: FiniteFloat = Field(strict=True)
    send: SendEntry

    def create(self, task_id: UUID) -> Task:
        if self.send.start is None:
            raise ValueError("missing opening rules")
        task = self.send.start.create(task_id, self.trace_id, self.created)
        task.allow_returns = True
        self.send.apply(task)
        return task


type Event = Opened | Change | Fact | Unsent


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
    if prior.sealed and (
        isinstance(event, (SendEntry, Admit))
        or (isinstance(event, Reserve) and event.record.action != Action.STOP)
    ):
        raise ValueError("new claim on sealed task")
    task = prior.proposal()
    event.apply(task)
    return task
