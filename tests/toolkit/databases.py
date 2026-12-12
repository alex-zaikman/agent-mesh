"""Allocate isolated journal databases for local or PostgreSQL tests."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from sqlalchemy import URL, create_engine
from sqlalchemy.engine import make_url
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
