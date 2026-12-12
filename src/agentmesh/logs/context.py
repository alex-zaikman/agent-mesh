"""Bind request correlation to the current execution context."""

import logging
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from contextvars import Context, ContextVar, copy_context
from uuid import UUID

from agentmesh.contract.trace import CORRELATION_ENV, WAKE_CORRELATION_FIELD

_message: ContextVar[UUID | None] = ContextVar("message_id", default=None)
_identity: ContextVar[Mapping[str, str] | None] = ContextVar(
    "mesh_identity", default=None
)

_current: ContextVar[UUID | None] = ContextVar("correlation_id", default=None)


def current_correlation_id() -> UUID | None:
    """Return the active request correlation."""
    return _current.get()


@contextmanager
def correlation(
    value: UUID | None, *, message_id: UUID | None = None
) -> Generator[None]:
    """Bind a request scope and restore it in the same task on exit."""
    with _current.set(value), _message.set(message_id):
        yield


def without_request_context() -> Context:
    """Copy host and launch context for a task shared by multiple requests."""
    context = copy_context()
    context.run(_current.set, None)
    context.run(_message.set, None)
    return context


@contextmanager
def child_correlation(environment: Mapping[str, str]) -> Generator[None]:
    """Bind the correlation supplied to a one-shot child."""
    value = environment.get(CORRELATION_ENV)
    with correlation(UUID(value) if value is not None else None):
        yield


@contextmanager
def wake_correlation(record: Mapping[str, object]) -> Generator[None]:
    """Bind correlation from one decoded daemon wake."""
    value = record[WAKE_CORRELATION_FIELD]
    if value is not None and not isinstance(value, str):
        raise ValueError("invalid wake correlation ID")
    with correlation(UUID(value) if value is not None else None):
        yield


@contextmanager
def log_identity(**fields: str) -> Generator[None]:
    """Associate launch metadata without shadowing the request scope."""
    fields.pop(_current.name, None)
    fields.pop(_message.name, None)
    with _identity.set(fields):
        yield


class ContextFilter(logging.Filter):
    """Enrich a handler's records with the active mesh context."""

    def filter(self, record: logging.LogRecord) -> bool:
        for key, value in (_identity.get() or {}).items():
            record.__dict__.setdefault(key, value)
        for variable in (_current, _message):
            if (identifier := variable.get()) is not None:
                record.__dict__.setdefault(variable.name, str(identifier))
        return True
