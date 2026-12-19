"""Persist a bounded snapshot per task on a single off-loop writer."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from sqlalchemy import URL, Column, Engine, Float, MetaData, Table, Text, Uuid, select
from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.exc import SQLAlchemyError

from agentmesh.database.connection import open_engine
from agentmesh.proc.tasks import run_blocking

JOURNAL_DIRECTORY = "mesh-tasks"

metadata = MetaData()
tasks = Table(
    "tasks",
    metadata,
    Column("id", Text, primary_key=True),
    Column("trace_id", Uuid, nullable=False, index=True),
    Column("snapshot", Text),
    Column("created", Float),
    Column("timeout", Float),
)


class JournalUnavailable(RuntimeError):
    """A task transaction could not be confirmed."""


class Journal:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def read(self) -> list[str]:
        metadata.create_all(self._engine)
        with self._engine.connect() as connection:
            connection.execute(select(tasks).limit(0))
            active = select(tasks.c.snapshot).where(tasks.c.snapshot.is_not(None))
            return list(connection.scalars(active))

    def expire(self, key: UUID, created: float, timeout: float) -> None:
        """Discard authority and keep only the timing needed for late deliveries."""
        query = tasks.update().where(tasks.c.id == str(key))
        with self._engine.begin() as connection:
            connection.execute(
                query.values(snapshot=None, created=created, timeout=timeout)
            )

    def expiry(self, key: UUID) -> tuple[float, float] | None:
        query = select(tasks.c.created, tasks.c.timeout).where(
            tasks.c.id == str(key), tasks.c.snapshot.is_(None)
        )
        with self._engine.connect() as connection:
            row = connection.execute(query).one_or_none()
            return (row.created, row.timeout) if row else None

    def write(self, key: UUID, trace_id: UUID, snapshot: str) -> None:
        query = insert(tasks).values(id=str(key), trace_id=trace_id, snapshot=snapshot)
        with self._engine.begin() as connection:
            connection.execute(
                query.on_conflict_do_update(
                    index_elements=[tasks.c.id], set_={"snapshot": snapshot}
                )
            )

    def remove(self, key: UUID) -> None:
        with self._engine.begin() as connection:
            connection.execute(tasks.delete().where(tasks.c.id == str(key)))


async def finish[T](operation: Callable[[], T]) -> T:
    """Drain a submitted transaction before releasing its owner's lock."""
    try:
        return await run_blocking(operation)
    except SQLAlchemyError as error:
        raise JournalUnavailable("task store unavailable") from error


@asynccontextmanager
async def open_journal(store: Path | None) -> AsyncGenerator[Journal]:
    with TemporaryDirectory() as scratch:
        directory = (store or Path(scratch)) / JOURNAL_DIRECTORY
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        url = URL.create("sqlite", database=str(directory / "journal.sqlite"))
        with open_engine(url) as engine:
            yield Journal(engine)
