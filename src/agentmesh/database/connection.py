"""Open or borrow a database engine at the application's lifetime boundary."""

from __future__ import annotations

from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass
from sqlite3 import Connection
from typing import Protocol, runtime_checkable

from opentelemetry import trace
from sqlalchemy import URL, Engine, create_engine, event, make_url

from agentmesh.settings.database import DatabaseSettings

type DatabaseTarget = str | URL | Engine


@dataclass(frozen=True, slots=True)
class EngineFactory:
    """Apply the host's instrumentation only to pools created here."""

    observe: Callable[[Engine], object] | None = None

    @contextmanager
    def open(self, url: URL) -> Generator[Engine]:
        require_persistent(url)
        engine = create_engine(url, pool_pre_ping=True, hide_parameters=True)
        try:
            if engine.dialect.name == "sqlite":
                event.listen(engine, "connect", _enable_foreign_keys)
            if self.observe is not None:
                self.observe(engine)
            yield engine
        finally:
            engine.dispose()


@runtime_checkable
class EngineHost(Protocol):
    @property
    def mesh_engines(self) -> EngineFactory: ...


def engine_factory() -> EngineFactory:
    """Resolve the installed host once at the store construction boundary."""
    host = trace.get_tracer_provider()
    return host.mesh_engines if isinstance(host, EngineHost) else EngineFactory()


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
    with engine_factory().open(make_url(database)) as engine:
        yield engine


def require_persistent(url: URL) -> None:
    """Reject database URLs that select ephemeral storage."""
    if url.get_backend_name() == "sqlite" and (
        url.database in {None, "", ":memory:", "file:", "file::memory:"}
        or url.query.get("mode") == "memory"
    ):
        raise ValueError("the database requires persistent storage")
