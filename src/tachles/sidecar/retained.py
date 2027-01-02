"""Compete on a task subject. A replay never hands the winner's right to a reader."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID, uuid7

from pydantic import Field

from tachles.bus.errors import BusError, PayloadTooLarge, StreamFull
from tachles.bus.history import Message, PositionChanged, TaskStream
from tachles.sidecar.entries import Record
from tachles.sidecar.history import Event, advance
from tachles.sidecar.state import Task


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
        # A filtered read or append can run ahead of the fully replayed prefix.
        self._observed = 0
        self._invalid = False
        self._views: dict[UUID, View] = {}
        self._branches: dict[UUID, UUID] = {}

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
        except (ValueError, KeyError) as error:
            self._invalid = True
            raise Unavailable("invalid task history") from error
        self._observed = max(self._observed, message.sequence)
        self._branches.update(dict.fromkeys(task.branches, key))
        self._views[key] = View(message.sequence, task)

    async def _position(self) -> int:
        # A concurrent write can advance the cache while this read is in flight.
        minimum = self._observed
        end = await self.stream.position()
        if end < minimum:
            self._invalid = True
        self._require_valid()
        self._observed = max(self._observed, end)
        return end

    async def refresh(self, key: UUID | None = None) -> None:
        prior = self._views.get(key) if key and self._cursor else None
        cursor = prior.sequence if prior else max(self._cursor, 1)
        end = await self._position()
        async for message in self.stream.read(cursor, end, key if prior else None):
            self._apply(message)
        self._require_valid()
        if not prior:
            self._cursor = max(self._cursor, end)

    async def lookup(self, key: UUID) -> View | None:
        await self.refresh(key)
        return self._views.get(key)

    async def branch(self, branch: UUID) -> View:
        if branch not in self._branches:
            await self.refresh()
        key = self._branches.get(branch)
        if key is None:
            raise Unavailable("branch not yet observed")
        current = await self.lookup(key)
        if current is None:
            raise Unavailable("missing branch owner")
        return current

    async def submit(self, key: UUID, prior: View | None, event: Event) -> bool:
        """Return true only to the live submitter of this exact write."""
        if not self._cursor:
            await self.refresh()
        if prior != self._views.get(key):
            return False
        advance(key, prior.task if prior else None, event)
        previous = prior.sequence if prior else 0
        await self._position()
        write = Write(task_id=key, previous=previous, write_id=uuid7(), event=event)
        data = write.model_dump_json().encode()
        try:
            seq = await self.stream.append(key, previous, data)
        except PositionChanged:
            return False
        except StreamFull, PayloadTooLarge:
            raise
        except BusError as error:
            end = await self._position()
            async for message in self.stream.read(previous, end, key):
                self._apply(message)
                return message.data == data
            raise Unavailable("task write unconfirmed") from error
        self._apply(Message(seq, self.stream.subjects.task(key), data))
        return True
