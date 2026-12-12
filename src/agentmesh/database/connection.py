"""Open or borrow a database engine at the application's lifetime boundary."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

from sqlalchemy import URL, Engine, create_engine

from agentmesh.settings.database import DatabaseSettings

type DatabaseTarget = str | URL | Engine


@contextmanager
def open_engine(database: DatabaseTarget | None = None) -> Generator[Engine]:
    """Dispose of an owned pool on exit and leave a borrowed engine with its owner."""
    if isinstance(database, Engine):
        yield database
        return

    if database is None:
        database = DatabaseSettings().database_url.get_secret_value()
    engine = create_engine(database, pool_pre_ping=True, hide_parameters=True)
    try:
        yield engine
    finally:
        engine.dispose()
