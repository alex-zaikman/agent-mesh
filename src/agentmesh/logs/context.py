"""Bind request correlation to the current execution context."""

import logging
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from contextvars import Context, ContextVar, copy_context
from copy import copy
from uuid import UUID

from agentmesh.contract.envelope import Envelope
from agentmesh.contract.protocol import Received
from agentmesh.contract.trace import (
    CORRELATION_ENV,
    DELIVERY_ENV,
    WAKE_CORRELATION_FIELD,
    WAKE_DELIVERY_FIELD,
    DeliveryContext,
)

_delivery: ContextVar[DeliveryContext | None] = ContextVar("delivery", default=None)


def current_delivery() -> DeliveryContext | None:
    """Identify the active durable input and the request it answers."""
    return _delivery.get()


@contextmanager
def message_context(message: Envelope) -> Generator[None]:
    delivery = (
        DeliveryContext(
            message_id=message.id,
            sender=message.sender,
            delivery_attempt=message.delivery_attempt,
            in_reply_to=message.in_reply_to,
        )
        if isinstance(message, Received)
        else None
    )
    with (
        correlation(message.correlation_id, message_id=message.id),
        _delivery.set(delivery),
    ):
        yield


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
    context.run(_delivery.set, None)
    return context


@contextmanager
def child_correlation(environment: Mapping[str, str]) -> Generator[None]:
    """Bind the correlation supplied to a one-shot child."""
    value = environment.get(CORRELATION_ENV)
    record = environment.get(DELIVERY_ENV)
    delivery = DeliveryContext.model_validate_json(record) if record else None
    with _runtime_correlation(value, delivery):
        yield


@contextmanager
def wake_correlation(record: Mapping[str, object]) -> Generator[None]:
    """Bind correlation from one decoded daemon wake."""
    value = record[WAKE_CORRELATION_FIELD]
    if value is not None and not isinstance(value, str):
        raise ValueError("invalid wake correlation ID")
    data = record.get(WAKE_DELIVERY_FIELD)
    delivery = DeliveryContext.model_validate(data) if data is not None else None
    with _runtime_correlation(value, delivery):
        yield


@contextmanager
def _runtime_correlation(
    value: str | None, delivery: DeliveryContext | None
) -> Generator[None]:
    with (
        _delivery.set(delivery),
        correlation(
            UUID(value) if value is not None else None,
            message_id=delivery.message_id if delivery else None,
        ),
    ):
        yield


@contextmanager
def log_identity(**fields: str) -> Generator[None]:
    """Associate launch metadata without shadowing the request scope."""
    fields.pop(_current.name, None)
    fields.pop(_message.name, None)
    with _identity.set(fields):
        yield


class ContextFilter(logging.Filter):
    """Capture log context on the emitting task before formatting or queuing."""

    def filter(self, record: logging.LogRecord) -> bool | logging.LogRecord:
        identity = _identity.get()
        identifiers = {
            variable.name: str(identifier)
            for variable in (_current, _message)
            if (identifier := variable.get()) is not None
        }
        if not identity and not identifiers:
            return True
        enriched = copy(record)
        for key, value in (identity or {}).items():
            enriched.__dict__.setdefault(key, value)
        enriched.__dict__.update(identifiers)
        return enriched
