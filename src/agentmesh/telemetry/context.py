"""Use the host provider or a non-recording context for identity-only work."""

from __future__ import annotations

from collections.abc import Callable, Coroutine, Generator, Mapping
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

from agentmesh.contract.trace import BOUND_TRACE_KEY, FALLBACK_KEY, new_trace_id
from agentmesh.telemetry import names

# The API returns a deferred proxy before the host installs a provider.
_PROXY_MODULE = "opentelemetry.metrics._internal"
_propagator = TraceContextTextMapPropagator()


@dataclass(frozen=True, slots=True)
class Parent:
    span_id: int
    flags: int

    @classmethod
    def unrecorded(cls) -> Parent:
        return cls(generated(), 0)

    def restore(self, identity: UUID) -> SpanContext:
        return SpanContext(identity.int, self.span_id, False, TraceFlags(self.flags))


def current() -> SpanContext:
    return trace.get_current_span().get_span_context()


def trace_id() -> UUID:
    """Snapshot the identity of an active operation for a receipt or handoff."""
    span = current()
    if not span.is_valid:
        raise RuntimeError("no active operation")
    return UUID(int=span.trace_id)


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
    start: int | None = None,
) -> Generator[Span]:
    base = _ambient_parent() if parent is None else parent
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
    with _active(span, fallback=fallback, end=True):
        try:
            yield span
        except BaseException as exc:
            error(type(exc).__name__)
            raise


def _ambient_parent() -> SpanContext:
    base = current()
    bound = context.get_value(BOUND_TRACE_KEY)
    if isinstance(bound, UUID) and base.trace_id != bound.int:
        return Parent.unrecorded().restore(bound)
    return base


@contextmanager
def _active(span: Span, *, fallback: bool, end: bool) -> Generator[None]:
    # The selected span supersedes any ID-only binding until this scope exits.
    active = context.set_value(BOUND_TRACE_KEY, None)
    token = context.attach(context.set_value(FALLBACK_KEY, fallback, active))
    try:
        with trace.use_span(
            span, end_on_exit=end, record_exception=False, set_status_on_exception=False
        ):
            yield
    finally:
        context.detach(token)


@contextmanager
def trace_scope() -> Generator[UUID]:
    """Group trusted task openings under one trace."""
    with operation(names.GROUP):
        yield trace_id()


def has_meter_provider() -> bool:
    provider = metrics.get_meter_provider()
    return (
        not isinstance(provider, metrics.NoOpMeterProvider)
        and type(provider).__module__ != _PROXY_MODULE
    )


@cache
def counter(name: str) -> metrics.Counter:
    return metrics.get_meter(names.SCOPE).create_counter(name)


@cache
def active(name: str) -> metrics.UpDownCounter:
    return metrics.get_meter(names.SCOPE).create_up_down_counter(name)


@cache
def duration(name: str) -> metrics.Histogram:
    return metrics.get_meter(names.SCOPE).create_histogram(name, unit=names.SECONDS)


type AsyncOperation[**P, T] = Callable[P, Coroutine[object, object, T]]


def instrument[**P, T](
    name: str,
) -> Callable[[AsyncOperation[P, T]], AsyncOperation[P, T]]:
    def decorate(function: AsyncOperation[P, T]) -> AsyncOperation[P, T]:
        @wraps(function)
        async def wrapped(*args: P.args, **kwargs: P.kwargs) -> T:
            with operation(name):
                return await function(*args, **kwargs)

        return wrapped

    return decorate


@contextmanager
def resume(parent: SpanContext) -> Generator[None]:
    # A saved opening can be synthetic. Only expose IDs of live SDK spans.
    with _active(NonRecordingSpan(parent), fallback=True, end=False):
        yield
