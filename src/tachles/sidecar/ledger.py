"""Settle single-writer task commits without exposing provisional authority."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from functools import partial
from typing import Any
from uuid import UUID, uuid7

from tachles.contract.protocol import Reason
from tachles.database.tasks import (
    Entry,
    Head,
    Journal,
    JournalUnavailable,
    Result,
    Version,
    Write,
    finish,
)
from tachles.proc.tasks import join_shutdown
from tachles.sidecar.entries import (
    Change,
    Fact,
    Published,
    Seal,
)
from tachles.sidecar.journal import Batch, Restored, replay
from tachles.sidecar.state import Task
from tachles.sidecar.task_events import TaskEvents
from tachles.telemetry import instruments, names

logger = logging.getLogger(__name__)


async def _outcome[T](work: Awaitable[T]) -> T | Exception:
    try:
        return await work
    except Exception as error:  # noqa: BLE001 - keep cancellation ahead of a cleanup error
        return error


async def drain[T](work: Coroutine[Any, Any, T]) -> T:
    """Own recording from the first lock wait through cleanup."""
    worker = asyncio.create_task(_outcome(work))
    try:
        result = await join_shutdown(worker)
    except asyncio.CancelledError:
        failure = worker.result()
        if isinstance(failure, Exception):
            logger.warning(
                "task cleanup failed during cancellation error=%s",
                type(failure).__name__,
            )
        raise
    if isinstance(result, Exception):
        raise result
    return result


class Conflict(Exception):
    """Only an explicit guard miss can restart a decision."""


@dataclass(frozen=True)
class Attempt:
    write: Write
    batch: Batch


def deactivate(task: Task) -> None:
    if not task.sealed:
        instruments.active(names.TASKS).add(-1)


class Ledger:
    """All calls except wake observations run under the owner's task lock."""

    def __init__(self, journal: Journal, events: TaskEvents) -> None:
        self.journal = journal
        self.events = events
        self.tasks: dict[UUID, Task] = {}
        self.branches: dict[UUID, UUID] = {}
        self.heads: dict[UUID, Head] = {}
        self.openings: dict[UUID, UUID] = {}
        self.dirty: set[UUID] = set()
        self.facts: dict[UUID, list[Fact]] = {}
        self.pending: dict[UUID, Attempt] = {}
        # Proven, but not yet handed off. The installed task remains the prior view.
        self.provisional: dict[UUID, Version] = {}

    def _install(self, task: Task) -> None:
        old = self.tasks.get(task.id)
        if old:
            for key in old.branches.keys() - task.branches.keys():
                self.branches.pop(key, None)
            task.wakes = max(task.wakes, old.wakes)
            task._unanswered = old._unanswered
        elif not task.sealed:
            instruments.active(names.TASKS).add(1)
        self.tasks[task.id] = task
        self.branches.update(dict.fromkeys(task.branches, task.id))

    def _restore(self, record: Restored) -> None:
        task = record.task
        key = task.id
        if key in self.openings and self.openings[key] != record.opening:
            raise JournalUnavailable("task opening changed")
        if prior := self.tasks.get(key):
            for delivery_key, delivery in prior.deliveries.items():
                # Keep the actual attachment slot so a failed handoff can clear it.
                current = task.deliveries.get(delivery_key)
                if current and (current.worker, current.attempt, current.branch) == (
                    delivery.worker,
                    delivery.attempt,
                    delivery.branch,
                ):
                    task.deliveries[delivery_key] = delivery
            for reason, count in prior.refusals.items():
                task.refusals[reason] = max(task.refusals.get(reason, 0), count)
            for fact in self.facts.get(key, ()):
                fact.apply(task)
            if task.sealed:
                deactivate(prior)
        self.heads[key] = record.head
        self.openings[key] = record.opening
        self._install(task)

    async def expiry(self, key: UUID) -> tuple[float, float] | None:
        return await drain(finish(partial(self.journal.expiry, key)))

    async def _read(self, key: UUID | None = None) -> list[Restored]:
        return await drain(finish(partial(self.journal.read, replay, key)))

    async def restore(self) -> None:
        for record in await self._read():
            self._restore(record)

    async def decide[T](
        self, key: UUID | None, decide: Callable[[], Awaitable[T]]
    ) -> T:
        if key:
            await self.resolve(key)
        try:
            return await decide()
        except Conflict:
            if key is None:
                raise JournalUnavailable("unknown task") from None
        records = await self._read(key)
        if not records:
            raise JournalUnavailable("task no longer active")
        self._restore(records[0])
        try:
            return await decide()
        except Conflict as error:
            raise JournalUnavailable("repeated task conflict") from error

    def pending_publication(self, task: UUID, operation: str) -> bool:
        return task in self.pending and any(
            isinstance(fact, Published) and fact.key == operation
            for fact in self.facts.get(task, ())
        )

    def observe(self, task: Task, fact: Fact) -> None:
        facts = self.facts.setdefault(task.id, [])
        if fact in facts:
            return
        if isinstance(fact, Seal):
            deactivate(task)
        fact.apply(task)
        facts.append(fact)
        self.dirty.add(task.id)

    def _attempt(
        self,
        task: Task,
        change: Change | None = None,
        *,
        reverse: bool = False,
        expire: bool = False,
    ) -> Attempt:
        key = task.id
        head = self.heads.get(key)
        prior = head.version if head else None
        if reverse and (prior is None or prior != self.provisional.get(key)):
            raise JournalUnavailable("cannot reverse a non-tail change")
        batch = Batch(
            facts=() if expire else tuple(self.facts.get(key, ())),
            change=change,
            reverse=reverse,
        )
        append = bool(batch.facts or change or reverse)
        version = Version((prior.revision if prior else 0) + int(append), uuid7())
        next_head = Head(
            key,
            task.trace_id,
            *task.timing,
            version,
            expire,
            0 if expire else task.wakes,
        )
        entry = Entry(version, batch.kind, batch.model_dump_json()) if append else None
        counts = {} if expire else {r.value: v for r, v in task.refusals.items()}
        return Attempt(Write(key, prior, next_head, counts, entry), batch)

    def _settle(self, attempt: Attempt) -> None:
        write = attempt.write
        key = write.key
        head = write.head
        task = self.tasks.get(key)
        if head is None or head.expired:
            if task:
                deactivate(task)
                self.events.summary(task)
                del self.tasks[key]
                for branch in task.branches:
                    self.branches.pop(branch, None)
            self.heads.pop(key, None)
            self.openings.pop(key, None)
            self.facts.pop(key, None)
            self.dirty.discard(key)
            self.provisional.pop(key, None)
            return
        self.heads[key] = head
        self.openings.setdefault(key, head.version.write_id)
        if attempt.batch.change:
            self.provisional[key] = head.version
        if attempt.batch.reverse:
            self.provisional.pop(key, None)
        if task:
            pending = self.facts.get(key, [])
            del pending[: len(attempt.batch.facts)]
            if not pending:
                self.facts.pop(key, None)
            if not pending and task.wakes == head.wakes:
                self.dirty.discard(key)
            for name, total in write.counts.items():
                task.refusals[Reason(name)] = total

    async def _submit(self, attempt: Attempt, *, readback: bool = False) -> None:
        write = attempt.write
        key = write.key
        operation = self.journal.resolve if readback else self.journal.write
        result = await asyncio.to_thread(operation, write)
        if result in (Result.UNKNOWN, Result.INCONSISTENT):
            self.pending[key] = attempt
            raise JournalUnavailable("task write could not be verified")
        self.pending.pop(key, None)
        if result == Result.CONFLICT:
            if attempt.batch.reverse or (write.head and write.head.expired):
                raise JournalUnavailable("stale task cleanup")
            raise Conflict
        if result == Result.ABSENT:
            if readback:
                return
            raise JournalUnavailable("task write failed")
        self._settle(attempt)

    async def _undo(self, key: UUID) -> None:
        if key not in self.provisional:
            return
        task = self.tasks.get(key)
        if task is None:
            attempt = Attempt(
                Write(key, self.provisional[key], None, {}), Batch(reverse=True)
            )
        else:
            attempt = self._attempt(task, reverse=True)
        await self._submit(attempt)

    async def resolve(self, key: UUID) -> None:
        if attempt := self.pending.get(key):
            await drain(self._submit(attempt, readback=True))
        if key in self.provisional:
            await drain(self._undo(key))

    async def save(
        self,
        task: Task,
        change: Change | None = None,
        expose: Callable[[], None] | None = None,
    ) -> None:
        """No await between a successful live check, handoff and installation."""
        key = task.id
        attempt = self._attempt(task, change)
        try:
            await drain(self._submit(attempt))
            if expose:
                expose()
        except BaseException as error:
            if key in self.provisional:
                try:
                    await drain(self._undo(key))
                except JournalUnavailable:
                    if not isinstance(error, asyncio.CancelledError):
                        raise
                    logger.warning("cancelled task cleanup pending task=%s", key)
            raise
        if change:
            self.provisional.pop(key)
            self._install(task)

    async def maintain(self, now: float, *, close: bool = False) -> None:
        failed = False
        for key in self.pending.keys() | self.provisional.keys():
            try:
                await self.resolve(key)
            except JournalUnavailable:
                failed = True
        for key, task in list(self.tasks.items()):
            try:
                if key in self.pending or key in self.provisional:
                    continue
                if not close and task.expired(now):
                    await drain(self._submit(self._attempt(task, expire=True)))
                elif key in self.facts or (close and key in self.dirty):
                    await self.save(task)
            except JournalUnavailable, Conflict:
                failed = True
            finally:
                if close:
                    deactivate(task)
                    self.events.summary(task)
        if failed:
            raise JournalUnavailable("task cleanup pending")
