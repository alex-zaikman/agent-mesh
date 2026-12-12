"""Open or borrow a database engine at the application's lifetime boundary."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

from sqlalchemy import URL, Engine, create_engine, make_url

from agentmesh.settings.database import DatabaseSettings

type DatabaseTarget = str | URL | Engine


@contextmanager
def open_engine(database: DatabaseTarget | None = None) -> Generator[Engine]:
    """Dispose of an owned pool on exit and leave a borrowed engine with its owner."""
    if isinstance(database, Engine):
        require_persistent(database.url)
        yield database
        return

    if database is None:
        database = DatabaseSettings().database_url.get_secret_value()
    url = make_url(database)
    require_persistent(url)
    engine = create_engine(url, pool_pre_ping=True, hide_parameters=True)
    try:
        yield engine
    finally:
        engine.dispose()


def require_persistent(url: URL) -> None:
    """Reject database URLs that select ephemeral storage."""
    if url.get_backend_name() == "sqlite" and (
        url.database in {None, "", ":memory:", "file:", "file::memory:"}
        or url.query.get("mode") == "memory"
    ):
        raise ValueError("the database requires persistent storage")
