"""Compete on a task subject. A replay never hands the winner's right to a reader."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import NoReturn
from uuid import UUID, uuid7

from pydantic import Field, ValidationError

from tachles.bus.errors import BusError, PayloadTooLarge, Rejected, StreamFull
from tachles.bus.history import Message, PositionChanged, TaskStream
from tachles.contract.subjects import TASK_HISTORY_EMPTY, TASK_HISTORY_MARKER
from tachles.sidecar.entries import Record
from tachles.sidecar.history import Event, advance
from tachles.sidecar.state import Publication, Task

logger = logging.getLogger(__name__)
_INVALID_HISTORY = "invalid task history"
_UNCONFIRMED_WRITE = "task write unconfirmed"


class Unavailable(RuntimeError):
    """No authoritative answer yet. Keep the input pending."""


class Write(Record):
    task_id: UUID
    previous: int = Field(ge=0, strict=True)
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


@dataclass(slots=True)
class _Replay:
    views: dict[UUID, View]
    branches: dict[UUID, UUID]
    observed: int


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
        self._recover_lock = asyncio.Lock()

    def _invalidate(self, reason: str, error: BaseException | None = None) -> NoReturn:
        self._invalid = True
        logger.warning("%s", reason)
        raise Unavailable(reason) from error

    def _require_valid(self) -> None:
        if self._invalid:
            raise Unavailable("invalid or truncated task history")

    def _unconfirmed(self) -> Unavailable:
        logger.warning("%s", _UNCONFIRMED_WRITE)
        return Unavailable(_UNCONFIRMED_WRITE)

    def _apply(self, message: Message) -> None:
        replay = _Replay(self._views, self._branches, self._observed)
        self._stage(replay, message)
        self._observed = replay.observed

    def _stage(self, replay: _Replay, message: Message) -> None:
        # A different reader may have invalidated this guard during broker I/O.
        self._require_valid()
        try:
            record = Write.model_validate_json(message.data)
            key = record.task_id
            if message.subject != self.stream.subjects.task(key):
                raise ValueError("wrong task subject")
            prior = replay.views.get(key)
            if prior and prior.sequence >= message.sequence:
                return
            if record.previous != (prior.sequence if prior else TASK_HISTORY_EMPTY):
                raise ValueError("broken task chain")
            task = advance(key, prior.task if prior else None, record.event)
            if any(replay.branches.get(b, key) != key for b in task.branches):
                raise ValueError("ambiguous branch")
        except (ValidationError, ValueError, KeyError) as error:
            self._invalidate(_INVALID_HISTORY, error)
        replay.observed = max(replay.observed, message.sequence)
        replay.branches.update(dict.fromkeys(task.branches, key))
        replay.views[key] = View(message.sequence, task)

    async def _snapshot(self) -> tuple[int, datetime]:
        # A concurrent refresh can advance the cache while this read is in flight.
        minimum = self._observed
        try:
            end, created = await self.stream.snapshot()
        except Rejected as error:
            self._invalidate(_INVALID_HISTORY, error)
        self._bind(created, end, minimum)
        self._observed = max(self._observed, end)
        return end, created

    def _bind(self, created: datetime, end: int, minimum: int) -> None:
        if self._created is None:
            self._created = created
        elif created != self._created:
            self._invalidate("replaced task history")
        if end < minimum:
            self._invalidate("invalid or truncated task history")
        self._require_valid()

    async def refresh(self, key: UUID | None = None) -> None:
        """Replay every unseen record into a staged view of one generation."""
        self._require_valid()
        end, _created = await self._snapshot()
        replay = _Replay(dict(self._views), dict(self._branches), self._observed)
        try:
            async for message in self.stream.read(
                max(self._cursor, TASK_HISTORY_MARKER), end
            ):
                self._stage(replay, message)
        except Rejected as error:
            self._invalidate(_INVALID_HISTORY, error)
        live_end, _live_created = await self._snapshot()
        # A concurrent refresh may already have published a longer prefix.
        if end < self._cursor:
            return
        self._views = replay.views
        self._branches = replay.branches
        self._observed = max(self._observed, replay.observed, live_end)
        self._cursor = max(self._cursor, end)

    def tasks(self) -> Iterator[Task]:
        return (view.task for view in self._views.values())

    def cached(self, key: UUID) -> Task | None:
        view = self._view(key)
        return None if view is None else view.task

    def send(self, message_id: UUID) -> tuple[UUID, str, Publication] | None:
        for key, view in self._views.items():
            for sender, step in view.task.sends.items():
                if step.message_id == message_id:
                    return key, sender, step
        return None

    async def revisions(self, key: UUID) -> AsyncIterator[View]:
        """Recompute after every lost race. A stale read gives no authority."""
        previous = TASK_HISTORY_EMPTY
        while True:
            view = await self.lookup(key)
            if not view or view.sequence <= previous:
                raise Unavailable("no fresh task revision")
            yield view
            previous = view.sequence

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

    def _pending_matches(self, key: UUID, event: Event) -> list[PendingWrite]:
        return [
            pending
            for pending in self._pending.values()
            if pending.task_id == key
            and pending.event == event
            and not pending.inflight
        ]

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
        except (Rejected, ValidationError, ValueError, KeyError) as error:
            self._invalidate(_INVALID_HISTORY, error)
        self._require_valid()
        return None

    def _settle(self, pending: PendingWrite, won: bool) -> bool:
        self._pending.pop(pending.write_id, None)
        self._require_valid()
        return won

    async def submit(self, key: UUID, prior: View | None, event: Event) -> bool:
        """Return true only to the live submitter of this exact write."""
        previous = prior.sequence if prior else TASK_HISTORY_EMPTY
        recovered = await self._recover(key, event)
        if isinstance(recovered, bool):
            return recovered
        if recovered is None:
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
        else:
            pending = recovered
        pending.inflight = True
        try:
            return await self._commit(pending)
        finally:
            pending.inflight = False

    async def _recover(self, key: UUID, event: Event) -> PendingWrite | bool | None:
        async with self._recover_lock:
            matches = self._pending_matches(key, event)
            if not matches:
                return None
            for pending in matches:
                pending.inflight = True
            try:
                outcomes: list[tuple[PendingWrite, bool | None]] = []
                for pending in matches:
                    outcomes.append((pending, await self._reconcile(pending)))
                if any(outcome is True for _pending, outcome in outcomes):
                    await self.refresh()
                    for pending, outcome in outcomes:
                        if outcome is not None:
                            self._settle(pending, outcome)
                    return True
                unknown = next(
                    (pending for pending, outcome in outcomes if outcome is None),
                    None,
                )
                if unknown is not None:
                    return unknown
                await self.refresh()
                for pending, _outcome in outcomes:
                    self._settle(pending, False)
                return False
            finally:
                for pending in matches:
                    pending.inflight = False

    async def _commit(self, pending: PendingWrite) -> bool:
        outcome = await self._reconcile(pending)
        if outcome is not None:
            await self.refresh()
            return self._settle(pending, outcome)
        try:
            await self.stream.append(pending.task_id, pending.previous, pending.data)
        except PositionChanged:
            outcome = await self._reconcile(pending)
            if outcome is None:
                raise self._unconfirmed()
            await self.refresh()
            return self._settle(pending, outcome)
        except StreamFull, PayloadTooLarge:
            self._pending.pop(pending.write_id, None)
            raise
        except BusError as error:
            try:
                outcome = await self._reconcile(pending)
            except (BusError, Unavailable) as recover:
                raise self._unconfirmed() from recover
            if outcome is None:
                raise self._unconfirmed() from error
            await self.refresh()
            return self._settle(pending, outcome)
        await self.refresh()
        return self._settle(pending, True)
