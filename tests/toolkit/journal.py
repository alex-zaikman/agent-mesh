"""Drive changes at the actual task journal commit boundary."""

from __future__ import annotations

import asyncio
import sqlite3
import threading
from collections.abc import AsyncGenerator, Callable, Coroutine, Iterator
from contextlib import (
    AbstractContextManager,
    ExitStack,
    asynccontextmanager,
    closing,
    contextmanager,
)
from pathlib import Path
from typing import Any
from uuid import UUID, uuid7

from sqlalchemy import event
from sqlalchemy.exc import OperationalError

from tachles.bus.client import Connection
from tachles.contract.envelope import MAX_ENVELOPE_BYTES
from tachles.contract.protocol import Send
from tachles.contract.wire import UnknownFields
from tachles.database.tasks import JOURNAL_DIRECTORY
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.entries import replay
from tachles.sidecar.link import AgentLink
from tachles.sidecar.publication import PublicationScope
from tachles.sidecar.state import LinkGeneration, Reserved, Task
from tachles.sidecar.tasks import Outcome, Tasks
from tests.toolkit.conversations import SOURCE, WORKER, opening, reserve
from tests.toolkit.processes import HUNG_TEST_GUARD


@asynccontextmanager
async def hold_commit(
    tasks: Tasks, *, number: int = 1
) -> AsyncGenerator[asyncio.Event]:
    engine = tasks._journal._engine
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()

    commits = iter(range(1, number + 1))

    @event.listens_for(engine, "commit")
    def pause(_connection: object) -> None:
        if next(commits, None) != number:
            return
        loop.call_soon_threadsafe(entered.set)
        if not release.wait(HUNG_TEST_GUARD):
            raise TimeoutError("journal commit was not released")

    try:
        yield entered
    finally:
        release.set()
        # Remove only after the writer has returned from the listener.
        async with tasks._lock:
            event.remove(engine, "commit", pause)


@asynccontextmanager
async def during_commit[T](
    owner: Tasks,
    work: Coroutine[Any, Any, T],
    *,
    number: int = 1,
    fault: AbstractContextManager[None] | None = None,
) -> AsyncGenerator[asyncio.Task[T]]:
    """Pause work at a commit and release the writer before joining it."""
    with closing(work), ExitStack() as stack:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            asyncio.TaskGroup() as group,
            hold_commit(owner, number=number) as entered,
        ):
            if fault:
                stack.enter_context(fault)
            caller = group.create_task(work)
            await entered.wait()
            yield caller
    caller.result()


async def reserve_during_commit(
    owner: Tasks, request: Send, change: Callable[[], None]
) -> Reserved | Outcome:
    async def publish() -> Reserved | Outcome:
        with PublicationScope(LinkGeneration(), (), MAX_ENVELOPE_BYTES) as scope:
            return await owner.reserve(request, WORKER, lambda: True, publication=scope)

    async with during_commit(owner, publish()) as pending:
        change()
    return pending.result()


def database(store: Path) -> Path:
    return store / JOURNAL_DIRECTORY / "journal.sqlite"


@contextmanager
def disk(store: Path) -> Iterator[sqlite3.Connection]:
    with closing(sqlite3.connect(database(store))) as db, db:
        yield db


def read_task(owner: Tasks, key: UUID) -> Task:
    (record,) = owner._journal.read(replay, key)
    return record.task


def _advance_write_id(db: sqlite3.Connection, key: str) -> int:
    return db.execute(
        "UPDATE tasks SET write_id=? WHERE id=?", (uuid7().hex, key)
    ).rowcount


def conflict(store: Path, key: UUID) -> None:
    """Advance just the summary token on a second connection."""
    with disk(store) as db:
        assert _advance_write_id(db, str(key)) == 1


@contextmanager
def miss_guards(owner: Tasks, *, times: int = 1, skip: int = 0) -> Iterator[None]:
    engine = owner._journal._engine
    attempts = iter(range(skip + times))
    changed: list[int] = []

    @event.listens_for(engine, "before_cursor_execute")
    def miss(connection, cursor, statement, parameters, context, many):
        if statement.startswith("UPDATE tasks SET") and next(attempts, -1) >= skip:
            with closing(sqlite3.connect(engine.url.database)) as peer, peer:
                changed.append(_advance_write_id(peer, parameters[-3]))

    try:
        yield
        assert changed == [1] * times
    finally:
        event.remove(engine, "before_cursor_execute", miss)


@contextmanager
def lost_ack(
    owner: Tasks, *, number: int = 1, offline: bool = False, commit: bool = True
) -> Iterator[None]:
    """Drop one acknowledgement after checking visibility outside the writer."""
    engine = owner._journal._engine
    attempts = iter(range(1, number + 1))
    lost = threading.Event()

    def failure() -> OperationalError:
        return OperationalError("journal", (), sqlite3.OperationalError("offline"))

    @event.listens_for(engine, "commit")
    def interrupt(connection):
        if next(attempts, None) != number:
            return
        if commit:
            raw = connection.connection.driver_connection
            query = "SELECT id,write_id FROM tasks ORDER BY id"
            expected = raw.execute(query).fetchall()
            raw.commit()
            with closing(sqlite3.connect(engine.url.database)) as peer:
                assert peer.execute(query).fetchall() == expected
        lost.set()
        raise failure()

    @event.listens_for(engine, "before_cursor_execute")
    def refuse(connection, cursor, statement, parameters, context, many):
        if offline and lost.is_set() and statement.startswith("SELECT"):
            raise failure()

    try:
        yield
    finally:
        event.remove(engine, "commit", interrupt)
        event.remove(engine, "before_cursor_execute", refuse)
        assert lost.is_set(), f"fault did not fire on commit {number}"


@contextmanager
def reject_write(store: Path, target: str) -> Iterator[None]:
    with disk(store) as db:
        db.execute(
            f"CREATE TRIGGER reject BEFORE {target} BEGIN SELECT RAISE(FAIL,'offline'); END"
        )
    try:
        yield
    finally:
        with disk(store) as db:
            db.execute("DROP TRIGGER reject")


async def cancel_at_failed_read[T](owner: Tasks, work: Coroutine[Any, Any, T]) -> None:
    """Queue caller cancellation before the SQLite worker reports its error."""
    loop = asyncio.get_running_loop()
    engine = owner._journal._engine

    @event.listens_for(engine, "before_cursor_execute")
    def fail(connection, cursor, statement, parameters, context, many):
        if statement.startswith("SELECT"):
            loop.call_soon_threadsafe(caller.cancel)
            raise OperationalError(
                statement, parameters, sqlite3.OperationalError("offline")
            )

    try:
        caller = asyncio.create_task(work)
        await caller
    finally:
        event.remove(engine, "before_cursor_execute", fail)


async def await_commit[T](
    _: Tasks, work: Coroutine[Any, Any, T], *, fault: AbstractContextManager[None]
) -> None:
    with fault:
        await work


async def cancel_at_commit[T](
    owner: Tasks,
    work: Coroutine[Any, Any, T],
    *,
    number: int = 1,
    fault: AbstractContextManager[None] | None = None,
) -> None:
    async with during_commit(owner, work, number=number, fault=fault) as caller:
        caller.cancel()


async def cancel_waiter[T](owner: Tasks, work: Coroutine[Any, Any, T]) -> None:
    """An unrelated task holds the lock until the caller has been cancelled."""
    with closing(work):
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            asyncio.TaskGroup() as group,
            hold_commit(owner) as entered,
        ):
            writer = group.create_task(reserve(owner, opening()))
            await entered.wait()
            caller = group.create_task(work)
            while not owner._lock._waiters:
                if caller.done():
                    caller.result()
                    raise AssertionError("operation completed without waiting")
                await asyncio.sleep(0)
            caller.cancel()
    writer.result()
    caller.result()


def publishing_link(
    owner: Tasks, bus: Connection, *, durable: bool = False
) -> AgentLink:
    return AgentLink(
        SOURCE,
        bus,
        UnknownFields.REJECT,
        tasks=owner,
        stream=SidecarSettings() if durable else None,
        capacity=1,
        can_dispatch=lambda: True,
        io_timeout=HUNG_TEST_GUARD,
    )
