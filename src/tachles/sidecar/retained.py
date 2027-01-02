"""Compete on a task subject. A replay never hands the winner's right to a reader."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import NoReturn
from uuid import UUID, uuid7

from pydantic import Field, ValidationError

from tachles.bus.errors import BusError, PayloadTooLarge, Rejected, StreamFull
from tachles.bus.history import Message, PositionChanged, TaskStream
from tachles.sidecar.entries import Record
from tachles.sidecar.history import Event, advance
from tachles.sidecar.state import Task

logger = logging.getLogger(__name__)


class Unavailable(RuntimeError):
    """No authoritative answer yet. Keep the input pending."""


class Write(Record):
    task_id: UUID
    previous: int = Field(ge=0)
    write_id: UUID
    event: Event


@dataclass(frozen=True, slots=True)
class View:
    sequence: int
    task: Task


@dataclass(slots=True)
class PendingWrite:
    task_id: UUID
    previous: int
    write_id: UUID
    event: Event
    data: bytes
    inflight: bool = False


class History:
    """A disposable index local to one guard. Only conditional writes confer rights."""

    def __init__(self, stream: TaskStream) -> None:
        self.stream = stream
        # Zero until the entire startup prefix has passed validation.
        self._cursor = 0
        self._observed = 0
        self._created: datetime | None = None
        self._invalid = False
        self._views: dict[UUID, View] = {}
        self._branches: dict[UUID, UUID] = {}
        # Unconfirmed writes stay keyed by write_id so a successor cannot hide them.
        self._pending: dict[UUID, PendingWrite] = {}

    def _invalidate(self, reason: str, error: BaseException | None = None) -> NoReturn:
        self._invalid = True
        logger.warning("%s", reason)
        raise Unavailable(reason) from error

    def _require_valid(self) -> None:
        if self._invalid:
            raise Unavailable("invalid or truncated task history")

    def _apply(self, message: Message) -> None:
        # A different reader may have invalidated this guard during broker I/O.
        self._require_valid()
        try:
            record = Write.model_validate_json(message.data)
            key = record.task_id
            if message.subject != self.stream.subjects.task(key):
                raise ValueError("wrong task subject")
            prior = self._views.get(key)
            if prior and prior.sequence >= message.sequence:
                return
            if record.previous != (prior.sequence if prior else 0):
                raise ValueError("broken task chain")
            task = advance(key, prior.task if prior else None, record.event)
            if any(self._branches.get(b, key) != key for b in task.branches):
                raise ValueError("ambiguous branch")
        except ValidationError as error:
            self._invalidate("invalid task history", error)
        except (ValueError, KeyError) as error:
            self._invalidate("invalid task history", error)
        self._observed = max(self._observed, message.sequence)
        self._branches.update(dict.fromkeys(task.branches, key))
        self._views[key] = View(message.sequence, task)

    async def _position(self) -> int:
        # A concurrent write can advance the cache while this read is in flight.
        minimum = self._observed
        try:
            end, created = await self.stream.snapshot()
        except Rejected as error:
            self._invalidate("invalid task history", error)
        if self._created is None:
            self._created = created
        elif created != self._created:
            self._invalidate("replaced task history")
        if end < minimum:
            self._invalidate("invalid or truncated task history")
        self._require_valid()
        self._observed = max(self._observed, end)
        return end

    async def refresh(self, key: UUID | None = None) -> None:
        """Replay every unseen record."""
        self._require_valid()
        end = await self._position()
        try:
            async for message in self.stream.read(max(self._cursor, 1), end):
                self._apply(message)
        except Rejected as error:
            self._invalidate("invalid task history", error)
        self._require_valid()
        self._cursor = max(self._cursor, end)

    async def lookup(self, key: UUID) -> View | None:
        await self.refresh()
        return self._view(key)

    async def branch(self, branch: UUID) -> View:
        await self.refresh()
        key = self._branches.get(branch)
        if key is None:
            raise Unavailable("branch not yet observed")
        current = self._view(key)
        if current is None:
            raise Unavailable("missing branch owner")
        return current

    def _view(self, key: UUID) -> View | None:
        view = self._views.get(key)
        if view is None:
            return None
        return View(view.sequence, view.task.proposal())

    def _resume(self, key: UUID, event: Event) -> PendingWrite | None:
        for pending in self._pending.values():
            if (
                pending.task_id == key
                and pending.event == event
                and not pending.inflight
            ):
                return pending
        return None

    async def _reconcile(self, pending: PendingWrite) -> bool | None:
        """Return True if this write occupies its predecessor, False if another does."""
        await self.refresh()
        try:
            async for message in self.stream.read(
                pending.previous, self._cursor, pending.task_id
            ):
                record = Write.model_validate_json(message.data)
                if (
                    record.task_id != pending.task_id
                    or record.previous != pending.previous
                ):
                    raise ValueError("broken task chain")
                self._require_valid()
                return record.write_id == pending.write_id
        except ValidationError as error:
            self._invalidate("invalid task history", error)
        except (Rejected, ValueError, KeyError) as error:
            self._invalidate("invalid task history", error)
        self._require_valid()
        return None

    def _settle(self, pending: PendingWrite, won: bool) -> bool:
        self._pending.pop(pending.write_id, None)
        self._require_valid()
        return won

    async def submit(self, key: UUID, prior: View | None, event: Event) -> bool:
        """Return true only to the live submitter of this exact write."""
        previous = prior.sequence if prior else 0
        pending = self._resume(key, event)
        if pending is None:
            await self.refresh()
            if prior != self._view(key):
                return False
            advance(key, prior.task if prior else None, event)
            write = Write(task_id=key, previous=previous, write_id=uuid7(), event=event)
            pending = PendingWrite(
                task_id=key,
                previous=previous,
                write_id=write.write_id,
                event=event,
                data=write.model_dump_json().encode(),
            )
            self._pending[pending.write_id] = pending
        pending.inflight = True
        try:
            return await self._commit(pending)
        finally:
            pending.inflight = False

    async def _commit(self, pending: PendingWrite) -> bool:
        outcome = await self._reconcile(pending)
        if outcome is not None:
            return self._settle(pending, outcome)
        try:
            await self.stream.append(pending.task_id, pending.previous, pending.data)
        except PositionChanged:
            outcome = await self._reconcile(pending)
            if outcome is None:
                raise Unavailable("task write unconfirmed")
            return self._settle(pending, outcome)
        except StreamFull, PayloadTooLarge:
            self._pending.pop(pending.write_id, None)
            raise
        except BusError as error:
            try:
                outcome = await self._reconcile(pending)
            except (BusError, Unavailable) as recover:
                raise Unavailable("task write unconfirmed") from recover
            if outcome is None:
                raise Unavailable("task write unconfirmed") from error
            return self._settle(pending, outcome)
        await self.refresh()
        return self._settle(pending, True)
