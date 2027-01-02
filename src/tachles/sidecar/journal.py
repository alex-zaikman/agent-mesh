"""Translate the single-writer journal, including its provisional tail."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from uuid import UUID

from tachles.contract.protocol import Reason
from tachles.database.tasks import Entry, Head, Kind
from tachles.sidecar.entries import (
    Admit,
    Change,
    Fact,
    Finish,
    Record,
    Reserve,
    Retired,
    SendEntry,
)
from tachles.sidecar.state import Task


class Batch(Record):
    facts: tuple[Fact, ...] = ()
    change: Change | None = None
    reverse: bool = False

    @property
    def kind(self) -> Kind:
        if self.reverse:
            if self.change:
                raise ValueError("reversal with change")
            return Kind.REVERSE
        match self.change:
            case SendEntry():
                return Kind.OPEN if self.change.start else Kind.SEND
            case Admit():
                return Kind.ADMIT
            case Reserve():
                return Kind.RESERVE
            case Finish():
                return Kind.FINISH
        if not self.facts:
            raise ValueError("empty batch")
        return (
            Kind.RETIRE
            if any(isinstance(f, Retired) for f in self.facts)
            else Kind.FACTS
        )


@dataclass(frozen=True)
class Restored:
    head: Head
    opening: UUID
    task: Task


def _apply(task: Task, change: Change) -> None:
    if (
        isinstance(change, Admit)
        and change.key not in task.deliveries
        and task.turns_exhausted
    ):
        raise ValueError("over-budget journal admission")
    change.apply(task)


def replay(head: Head, counts: dict[str, int], rows: Iterator[Entry]) -> Restored:
    """Delay a change by one entry so a reversal never has to undo it."""
    task = None
    opening = None
    pending: Change | None = None
    revision = 0
    for row in rows:
        revision += 1
        batch = Batch.model_validate_json(row.data)
        if row.version.revision != revision or batch.kind != row.kind:
            raise ValueError("invalid entry sequence")
        if task is None:
            if (
                not isinstance(batch.change, SendEntry)
                or not batch.change.start
                or batch.facts
            ):
                raise ValueError("missing opening")
            opening = row.version.write_id
            if batch.change.start.budget.timeout != head.timeout:
                raise ValueError("opening deadline mismatch")
            task = batch.change.start.create(head.id, head.trace_id, head.created)
        elif batch.kind == Kind.OPEN:
            raise ValueError("duplicate opening")
        if batch.reverse:
            if pending is None or (isinstance(pending, SendEntry) and pending.start):
                raise ValueError("invalid reversal")
        elif pending:
            _apply(task, pending)
        for fact in batch.facts:
            fact.apply(task)
        pending = batch.change
    if task is None or opening is None or revision != head.version.revision:
        raise ValueError("incomplete task history")
    if pending:
        _apply(task, pending)
    task.wakes = head.wakes
    task.refusals = {Reason(k): v for k, v in counts.items()}
    return Restored(head, opening, task)
