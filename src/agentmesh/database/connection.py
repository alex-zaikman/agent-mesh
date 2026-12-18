"""Open or borrow a database engine at the application's lifetime boundary."""

from __future__ import annotations

from collections.abc import Callable, Generator
from contextlib import contextmanager
from sqlite3 import Connection

from sqlalchemy import URL, Engine, create_engine, event, make_url

from agentmesh.settings.database import DatabaseSettings

type DatabaseTarget = str | URL | Engine


_observe: Callable[[Engine], object] | None = None


def observe_engines(callback: Callable[[Engine], object]) -> None:
    """Observe subsequently created engines without touching borrowed pools."""
    global _observe
    _observe = callback


def _enable_foreign_keys(connection: Connection, _record: object) -> None:
    connection.execute("PRAGMA foreign_keys=ON")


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
    if engine.dialect.name == "sqlite":
        event.listen(engine, "connect", _enable_foreign_keys)
    try:
        if _observe:
            _observe(engine)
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
