"""Allocate isolated journal databases for local or PostgreSQL tests."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from os import getenv
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import URL, Engine, create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.pool import QueuePool
from sqlalchemy.schema import CreateSchema, DropSchema


def local_database(path: Path) -> URL:
    """Address a disposable local journal file."""
    return URL.create("sqlite", database=str(path))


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
