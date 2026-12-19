"""Bind request trace to the current execution context."""

from __future__ import annotations

import logging
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from contextvars import Context, ContextVar, copy_context
from copy import copy
from uuid import UUID

from opentelemetry import context as otel
from opentelemetry import trace

from agentmesh.contract.protocol import Received
from agentmesh.contract.trace import (
    BOUND_TRACE_KEY,
    DELIVERY_ENV,
    FALLBACK_KEY,
    TRACE_ENV,
    TRACE_ID_FIELD,
    TRACEPARENT_ENV,
    WAKE_DELIVERY_FIELD,
    DeliveryContext,
    MessageRef,
    new_trace_id,
    parse_trace_id,
)
from agentmesh.logs.events import ExportField

SPAN_ID_FIELD = "span_id"

# A nested log scope must not change the trace used to validate a receipt.
_delivery: ContextVar[tuple[DeliveryContext, UUID | None] | None] = ContextVar(
    "delivery", default=None
)


def current_delivery() -> DeliveryContext | None:
    """Identify the active input and the request it answers."""
    active = _delivery.get()
    return active[0] if active else None


def delivery_trace(parent: Received | MessageRef | None) -> UUID | None:
    """Resolve a known trace only for the exact delivery being answered."""
    if isinstance(parent, Received):
        return parent.trace_id
    active = _delivery.get()
    if parent is None or active is None:
        return None
    delivery, identity = active
    if (
        parent.message_id == delivery.message_id
        and parent.conversation_id == delivery.conversation_id
    ):
        return identity
    return None


@contextmanager
def message_context(message: Received) -> Generator[DeliveryContext]:
    delivery = DeliveryContext.model_validate(message, from_attributes=True)
    with _bind_delivery(message.trace_id, delivery):
        yield delivery


_message: ContextVar[UUID | None] = ContextVar(
    ExportField.MESSAGE_ID.value, default=None
)
_identity: ContextVar[Mapping[str, str] | None] = ContextVar(
    "mesh_identity", default=None
)


def current_trace_id() -> UUID | None:
    """Return the active request trace."""
    bound = otel.get_value(BOUND_TRACE_KEY)
    if isinstance(bound, UUID):
        return bound
    context = trace.get_current_span().get_span_context()
    return UUID(int=context.trace_id) if context.is_valid else None


def trace_or_new() -> UUID:
    """Snapshot a trusted request, or start an independent identity at ingress."""
    return current_trace_id() or new_trace_id()


@contextmanager
def bind_message(message_id: UUID | None) -> Generator[None]:
    """Set the message independently of the active operation's trace."""
    with _message.set(message_id):
        yield


@contextmanager
def bind_trace(
    value: UUID | None, *, message_id: UUID | None = None
) -> Generator[None]:
    """Bind a request scope and restore it in the same task on exit."""
    token = otel.attach(otel.set_value(BOUND_TRACE_KEY, value))
    try:
        with bind_message(message_id):
            yield
    finally:
        otel.detach(token)


def without_request_context() -> Context:
    """Copy host and launch context for a task shared by multiple requests."""
    context = copy_context()
    context.run(_message.set, None)
    context.run(_delivery.set, None)
    detached = otel.set_value(BOUND_TRACE_KEY, None)
    context.run(otel.attach, trace.set_span_in_context(trace.INVALID_SPAN, detached))
    return context


@contextmanager
def child_trace(environment: Mapping[str, str]) -> Generator[None]:
    """Bind the trace supplied to a one-shot child."""
    value = environment.get(TRACE_ENV)
    if not value and (parent := environment.get(TRACEPARENT_ENV)):
        parts = parent.split("-")
        value = parts[1] if len(parts) == 4 else None
    record = environment.get(DELIVERY_ENV)
    delivery = DeliveryContext.model_validate_json(record) if record else None
    with _bind_delivery(value, delivery):
        yield


@contextmanager
def wake_trace(record: Mapping[str, object]) -> Generator[None]:
    """Bind trace from one decoded daemon wake."""
    value = record[TRACE_ID_FIELD]
    if value is not None and not isinstance(value, str):
        raise ValueError("invalid wake trace ID")
    data = record.get(WAKE_DELIVERY_FIELD)
    delivery = DeliveryContext.model_validate(data) if data is not None else None
    with _bind_delivery(value, delivery):
        yield


@contextmanager
def _bind_delivery(
    value: UUID | str | None, delivery: DeliveryContext | None
) -> Generator[None]:
    identity = parse_trace_id(value) if value is not None else None
    with (
        _delivery.set((delivery, identity) if delivery else None),
        bind_trace(identity, message_id=delivery.message_id if delivery else None),
    ):
        yield


@contextmanager
def log_identity(**fields: str) -> Generator[None]:
    """Associate launch metadata without shadowing the request scope."""
    fields.pop(TRACE_ID_FIELD, None)
    fields.pop(_message.name, None)
    with _identity.set(fields):
        yield


def current_launch_id() -> str | None:
    return (_identity.get() or {}).get(ExportField.LAUNCH_ID.value)


class ContextFilter(logging.Filter):
    """Capture log context on the emitting task before formatting or queuing."""

    def filter(self, record: logging.LogRecord) -> bool | logging.LogRecord:
        identity = _identity.get()
        identifiers = {}
        if message := _message.get():
            identifiers[_message.name] = str(message)
        if identifier := current_trace_id():
            identifiers[TRACE_ID_FIELD] = identifier.hex
            span = trace.get_current_span()
            ctx = span.get_span_context()
            if (
                ctx.trace_id == identifier.int
                and ctx.is_valid
                and not otel.get_value(FALLBACK_KEY)
            ):
                identifiers[SPAN_ID_FIELD] = trace.format_span_id(ctx.span_id)
        if not identity and not identifiers:
            return True
        enriched = copy(record)
        for key, value in (identity or {}).items():
            enriched.__dict__.setdefault(key, value)
        enriched.__dict__.update(identifiers)
        return enriched
