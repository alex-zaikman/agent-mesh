"""Persist a bounded snapshot per task on a single off-loop writer."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from sqlalchemy import URL, Column, Engine, MetaData, Table, Text, select
from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.exc import SQLAlchemyError

from agentmesh.database.connection import open_engine

metadata = MetaData()
tasks = Table(
    "tasks", metadata, Column("id", Text, primary_key=True), Column("snapshot", Text)
)


class JournalUnavailable(RuntimeError):
    """A task transaction could not be confirmed."""


class Journal:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def read(self) -> list[str]:
        metadata.create_all(self._engine)
        with self._engine.connect() as connection:
            active = select(tasks.c.snapshot).where(tasks.c.snapshot.is_not(None))
            return list(connection.scalars(active))

    def expired(self, key: UUID) -> bool:
        query = select(tasks.c.id).where(
            tasks.c.id == str(key), tasks.c.snapshot.is_(None)
        )
        with self._engine.connect() as connection:
            return connection.scalar(query) is not None

    def write(self, key: UUID, snapshot: str | None) -> None:
        # Retain only the ID after expiry so a retry cannot recreate authority.
        query = insert(tasks).values(id=str(key), snapshot=snapshot)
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
    task = asyncio.create_task(asyncio.to_thread(operation))
    cancelled = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            cancelled = error
        except SQLAlchemyError as error:
            raise JournalUnavailable("task store unavailable") from error
    value = task.result()
    if cancelled is not None:
        raise cancelled
    return value


@asynccontextmanager
async def open_journal(store: Path | None) -> AsyncGenerator[Journal]:
    with TemporaryDirectory() as scratch:
        directory = (store or Path(scratch)) / "mesh-tasks"
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        url = URL.create("sqlite", database=str(directory / "journal.sqlite"))
        with open_engine(url) as engine:
            yield Journal(engine)
