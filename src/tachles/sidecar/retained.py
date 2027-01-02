"""Compete on a task subject. A replay never hands the winner's right to a reader."""

from __future__ import annotations

import logging
from dataclasses import dataclass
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


class History:
    """A disposable index local to one guard. Only conditional writes confer rights."""

    def __init__(self, stream: TaskStream) -> None:
        self.stream = stream
        # Zero until the entire startup prefix has passed validation.
        self._cursor = 0
        self._observed = 0
        self._invalid = False
        self._views: dict[UUID, View] = {}
        self._branches: dict[UUID, UUID] = {}
        # Unconfirmed writes stay here so the live submitter can still win.
        self._pending: dict[UUID, bytes] = {}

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
        end = await self.stream.position()
        if end < minimum:
            self._invalidate("invalid or truncated task history")
        self._require_valid()
        self._observed = max(self._observed, end)
        return end

    async def refresh(self, key: UUID | None = None) -> None:
        """Replay every unseen record. A task id never skips another subject."""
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
        return self._views.get(key)

    async def branch(self, branch: UUID) -> View:
        await self.refresh()
        key = self._branches.get(branch)
        if key is None:
            raise Unavailable("branch not yet observed")
        current = self._views.get(key)
        if current is None:
            raise Unavailable("missing branch owner")
        return current

    async def _retained(self, key: UUID) -> bytes | None:
        view = self._views.get(key)
        if view is None:
            return None
        async for message in self.stream.read(view.sequence - 1, view.sequence):
            return message.data
        return None

    async def _won(self, key: UUID) -> bool:
        pending = self._pending.get(key)
        if pending is None or await self._retained(key) != pending:
            return False
        del self._pending[key]
        return True

    async def submit(self, key: UUID, prior: View | None, event: Event) -> bool:
        """Return true only to the live submitter of this exact write."""
        await self.refresh()
        if await self._won(key):
            return True
        if prior != self._views.get(key):
            self._pending.pop(key, None)
            return False
        advance(key, prior.task if prior else None, event)
        previous = prior.sequence if prior else 0
        write = Write(task_id=key, previous=previous, write_id=uuid7(), event=event)
        data = write.model_dump_json().encode()
        self._pending[key] = data
        try:
            seq = await self.stream.append(key, previous, data)
        except PositionChanged:
            self._pending.pop(key, None)
            return False
        except StreamFull, PayloadTooLarge:
            self._pending.pop(key, None)
            raise
        except BusError as error:
            try:
                await self.refresh()
            except (BusError, Unavailable) as recover:
                raise Unavailable("task write unconfirmed") from recover
            if await self._won(key):
                return True
            if self._views.get(key) != prior:
                self._pending.pop(key, None)
                return False
            raise Unavailable("task write unconfirmed") from error
        self._apply(Message(seq, self.stream.subjects.task(key), data))
        self._pending.pop(key, None)
        return True
