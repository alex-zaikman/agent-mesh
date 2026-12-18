"""Use the host provider or a non-recording context for identity-only work."""

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from functools import cache, wraps
from secrets import randbits
from uuid import UUID

from opentelemetry import context, metrics, trace
from opentelemetry.trace import (
    NonRecordingSpan,
    Span,
    SpanContext,
    SpanKind,
    TraceFlags,
)
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from agentmesh.contract.trace import FALLBACK_KEY, new_trace_id
from agentmesh.telemetry import names

# The API returns a deferred proxy before the host installs a provider.
_PROXY_MODULE = "opentelemetry.metrics._internal"
_propagator = TraceContextTextMapPropagator()


@dataclass(frozen=True, slots=True)
class Parent:
    span_id: int
    flags: int

    def restore(self, identity: UUID) -> SpanContext:
        return SpanContext(identity.int, self.span_id, False, TraceFlags(self.flags))


def current() -> SpanContext:
    return trace.get_current_span().get_span_context()


def saved() -> Parent:
    ctx = current()
    return Parent(ctx.span_id, int(ctx.trace_flags))


def has_sdk_span() -> bool:
    return current().is_valid and not context.get_value(FALLBACK_KEY)


def grpc_metadata() -> tuple[tuple[str, str], ...]:
    return tuple(inject().items())


def inject() -> dict[str, str]:
    headers: dict[str, str] = {}
    if has_sdk_span():
        _propagator.inject(headers)
    return headers


def extract(headers: Mapping[str, str]) -> SpanContext:
    return trace.get_current_span(
        _propagator.extract(headers, context=context.Context())
    ).get_span_context()


def error(reason: str) -> None:
    span = trace.get_current_span()
    span.set_status(trace.StatusCode.ERROR)
    span.set_attribute(names.ERROR, reason)


def generated() -> int:
    while not (value := randbits(64)):
        pass
    return value


@contextmanager
def operation(
    name: str,
    *,
    parent: SpanContext | None = None,
    kind: SpanKind = SpanKind.INTERNAL,
    identity: UUID | None = None,
    start: int | None = None,
) -> Generator[Span]:
    base = current() if parent is None else parent
    if identity and base.trace_id != identity.int:
        base = SpanContext(identity.int, generated(), False, TraceFlags(0))
    explicit = trace.set_span_in_context(NonRecordingSpan(base), context.Context())
    span = trace.get_tracer(names.SCOPE).start_span(
        name, context=explicit, kind=kind, start_time=start
    )
    ctx = span.get_span_context()
    fallback = not ctx.is_valid or ctx.span_id == base.span_id
    if fallback:
        identifier = base.trace_id if base.is_valid else new_trace_id().int
        span = NonRecordingSpan(
            SpanContext(identifier, generated(), False, TraceFlags(0))
        )
    token = context.attach(context.set_value(FALLBACK_KEY, fallback))
    try:
        with trace.use_span(
            span,
            end_on_exit=True,
            record_exception=False,
            set_status_on_exception=False,
        ):
            try:
                yield span
            except BaseException as exc:
                error(type(exc).__name__)
                raise
    finally:
        context.detach(token)


@contextmanager
def trace_scope() -> Generator[UUID]:
    """Group trusted task openings under one trace."""
    with operation(names.GROUP):
        yield UUID(int=current().trace_id)


def has_meter_provider() -> bool:
    provider = metrics.get_meter_provider()
    return (
        not isinstance(provider, metrics.NoOpMeterProvider)
        and type(provider).__module__ != _PROXY_MODULE
    )


@cache
def counter(name: str):
    return metrics.get_meter(names.SCOPE).create_counter(name)


@cache
def active(name: str):
    return metrics.get_meter(names.SCOPE).create_up_down_counter(name)


@cache
def duration(name: str):
    return metrics.get_meter(names.SCOPE).create_histogram(name, unit=names.SECONDS)


def instrument(name: str):
    def decorate(function):
        @wraps(function)
        async def wrapped(*args, **kwargs):
            with operation(name):
                return await function(*args, **kwargs)

        return wrapped

    return decorate


@contextmanager
def resume(parent: SpanContext) -> Generator[None]:
    # A saved opening can be synthetic. Only expose IDs of live SDK spans.
    token = context.attach(context.set_value(FALLBACK_KEY, True))
    try:
        with trace.use_span(
            NonRecordingSpan(parent),
            record_exception=False,
            set_status_on_exception=False,
        ):
            yield
    finally:
        context.detach(token)
