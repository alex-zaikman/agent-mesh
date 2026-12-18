"""Allocate isolated journal databases for local or PostgreSQL tests."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from os import getenv
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import URL, Connection, Engine, create_engine, event, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.pool import QueuePool
from sqlalchemy.schema import CreateSchema, DropSchema

from agentmesh.contract.protocol import SendReceipt
from agentmesh.credentials.journal import Action
from agentmesh.database.allocations import allocations
from agentmesh.database.connection import open_engine
from agentmesh.database.journal import GrantRecord, MutationRecord
from agentmesh.database.tasks import tasks


def local_database(path: Path) -> URL:
    """Address a disposable local journal file."""
    return URL.create("sqlite", database=str(path))


def assert_turn_trace(
    store: Path, state: Path, receipt: SendReceipt, names: set[str]
) -> None:
    """Follow the operator's trace ID across both persistent stores."""
    (task_db,) = store.rglob("*.sqlite")
    (worker_db,) = state.glob("*.sqlite")
    trace = receipt.trace_id
    with open_engine(local_database(task_db)) as engine, engine.connect() as db:
        query = select(tasks.c.id).where(
            tasks.c.trace_id == trace, tasks.c.id == str(receipt.task_id)
        )
        assert db.scalars(query).one() == str(receipt.task_id)
    with open_engine(local_database(worker_db)) as engine, engine.connect() as db:
        query = (
            select(allocations.c.name, MutationRecord.action)
            .join(GrantRecord, allocations.c.sandbox_id == GrantRecord.sandbox_id)
            .join(MutationRecord, MutationRecord.grant_id == GrantRecord.grant_id)
            .where(
                allocations.c.trace_id == trace,
                GrantRecord.trace_id == trace,
                GrantRecord.task_id == str(receipt.task_id),
            )
        )
        assert sorted((name, action) for name, action in db.execute(query)) == sorted(
            (name, action) for name in names for action in Action
        )


@contextmanager
def postgres_schema(database_url: str) -> Iterator[URL]:
    """Isolate a test in a fresh schema on a disposable PostgreSQL instance."""
    schema = f"agentmesh_test_{uuid4().hex}"
    engine = create_engine(database_url, hide_parameters=True)
    try:
        with engine.begin() as connection:
            connection.execute(CreateSchema(schema))
        try:
            yield make_url(database_url).update_query_dict(
                {"options": f"-csearch_path={schema}"}
            )
        finally:
            with engine.begin() as connection:
                connection.execute(DropSchema(schema, cascade=True))
    finally:
        engine.dispose()


@contextmanager
def single_connection_engine(database_url: URL) -> Iterator[tuple[Engine, QueuePool]]:
    """Make checked-out connection leaks observable without waiting on a timeout."""
    engine = create_engine(database_url, pool_size=1, max_overflow=0, pool_timeout=0)
    pool = engine.pool
    assert isinstance(pool, QueuePool)
    try:
        yield engine, pool
    finally:
        engine.dispose()


@pytest.fixture
def journal_url(tmp_path: Path) -> Iterator[URL]:
    if postgres_url := getenv("AGENT_MESH_TEST_POSTGRES_URL"):
        with postgres_schema(postgres_url) as isolated_url:
            yield isolated_url
    else:
        yield local_database(tmp_path / "journal.db")


@contextmanager
def interrupt_commit(engine: Engine, *, rollback: bool) -> Iterator[None]:
    """Fail the database commit or lose the waiting caller during commit."""
    loop = asyncio.get_running_loop()
    caller = asyncio.current_task()
    assert caller

    def interrupt(connection: Connection) -> None:
        if rollback:
            raise SQLAlchemyError("commit refused")
        loop.call_soon_threadsafe(caller.cancel)

    event.listen(engine, "commit", interrupt)
    try:
        yield
    finally:
        event.remove(engine, "commit", interrupt)
