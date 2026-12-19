"""Optional host-owned SDK setup. Configure once, before opening a mesh."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from typing import Protocol

from opentelemetry import logs, metrics, trace
from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.logging.handler import LoggingHandler
from opentelemetry.instrumentation.sqlalchemy.engine import EngineTracer
from opentelemetry.sdk.logs import LoggerProvider, LogRecordLimits, ReadWriteLogRecord
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.metrics import (
    Counter,
    Histogram,
    MeterProvider,
    ObservableGauge,
    UpDownCounter,
)
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.metrics.view import DropAggregation, View
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, SpanLimits, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from agentmesh.contract.trace import FALLBACK_KEY
from agentmesh.database.connection import EngineFactory
from agentmesh.logs.routing import attach_exporter
from agentmesh.settings.logs import LogSettings
from agentmesh.spawner.receivers import host_receivers
from agentmesh.telemetry import names
from agentmesh.telemetry.providers import require_unconfigured

MAX_SERIES = 256
MAX_ATTRIBUTE_LENGTH = 256


def _database_span(span: ReadableSpan) -> ReadableSpan:
    """Drop statement text, exception details and connection identifiers."""
    attrs = span.attributes or {}
    vendor = attrs.get(names.DB_SYSTEM) or attrs.get(names.DB_SYSTEM_NAME)
    operation = span.name.split(" ", 1)[0].upper()
    if operation not in (
        "SELECT",
        "INSERT",
        "UPDATE",
        "DELETE",
        "CREATE",
        "DROP",
        "PRAGMA",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
    ):
        operation = "SQL"
    safe = {
        names.DB_SYSTEM: str(vendor) if vendor in ("postgresql", "sqlite") else "other"
    }
    if span.status.status_code == trace.StatusCode.ERROR:
        safe[names.ERROR] = "database"
    return ReadableSpan(
        operation,
        context=span.context,
        parent=span.parent,
        resource=span.resource,
        attributes=safe,
        kind=span.kind,
        status=trace.Status(span.status.status_code),
        start_time=span.start_time,
        end_time=span.end_time,
        instrumentation_scope=span.instrumentation_scope,
    )


class MeshSpans(BatchSpanProcessor):
    def on_end(self, span: ReadableSpan) -> None:
        scope = span.instrumentation_scope
        if not scope or scope.name not in (names.SCOPE, names.DB_SCOPE):
            return
        if scope.name == names.DB_SCOPE:
            span = _database_span(span)
        super().on_end(span)


class MeshLogProcessor(BatchLogRecordProcessor):
    def on_emit(self, log_record: ReadWriteLogRecord) -> None:
        record = log_record.log_record
        if record.context.get(FALLBACK_KEY):
            record.span_id = trace.INVALID_SPAN_ID
        super().on_emit(log_record)


class Connections:
    """Discard pool names, which can include host and database identifiers."""

    def __init__(self, meter: metrics.Meter) -> None:
        self.counter = meter.create_up_down_counter(names.DB_CONNECTIONS)

    def add(self, value: int, attributes: dict[str, str]) -> None:
        self.counter.add(value)


class MeshTracerProvider(TracerProvider):
    """Keep engine instrumentation and its parent spans on one provider."""

    def __init__(self, resource: Resource, meter: MeterProvider) -> None:
        super().__init__(
            resource=resource,
            span_limits=SpanLimits(max_attribute_length=MAX_ATTRIBUTE_LENGTH),
            meter_provider=meter,
        )
        self.mesh_receivers = host_receivers()
        connections = Connections(meter.get_meter(names.DB_SCOPE))
        tracer = self.get_tracer(names.DB_SCOPE)
        self.mesh_engines = EngineFactory(
            lambda engine: EngineTracer(tracer, engine, connections)
        )


def configure_telemetry(
    *, service_name: str, log_settings: LogSettings | None = None
) -> None:
    """Install process providers once, before starting workers.

    Raises RuntimeError if the application already owns any provider.
    """
    require_unconfigured()
    chosen = log_settings or LogSettings()
    resource = Resource({names.SERVICE: service_name})
    # Process providers can only be registered once. Build all three first.
    with ExitStack() as startup:
        meter = _configure_metrics(resource, startup)
        tracer = _configure_tracing(resource, meter, startup)
        logger = _configure_logging(resource, meter, startup)
        handler = LoggingHandler(logger_provider=logger)
        startup.callback(handler.close)
        trace.set_tracer_provider(tracer)
        if trace.get_tracer_provider() is not tracer:
            raise RuntimeError("Another host configured tracing during startup")
        metrics.set_meter_provider(meter)
        logs.set_logger_provider(logger)
        attach_exporter(handler, chosen.otlp_level)
        startup.pop_all()


class _Resource(Protocol):
    def shutdown(self) -> None: ...


@contextmanager
def _pending[T: _Resource](resource: T) -> Generator[T]:
    """Release a resource if its SDK owner fails to take it."""
    try:
        yield resource
    except BaseException:
        resource.shutdown()
        raise


def _configure_metrics(resource: Resource, startup: ExitStack) -> MeterProvider:
    with _pending(OTLPMetricExporter()) as exporter:
        reader = PeriodicExportingMetricReader(
            exporter,
            cardinality_limits={
                Counter: MAX_SERIES,
                Histogram: MAX_SERIES,
                UpDownCounter: MAX_SERIES,
                ObservableGauge: MAX_SERIES,
            },
        )
    with _pending(reader):
        meter = MeterProvider(
            resource=resource,
            metric_readers=[reader],
            views=[
                View(instrument_name="*", aggregation=DropAggregation()),
                View(meter_name=names.SCOPE),
                View(meter_name=names.DB_SCOPE),
                View(meter_name=names.SDK_SCOPE),
            ],
        )
    startup.callback(meter.shutdown)
    return meter


def _configure_tracing(
    resource: Resource, meter: MeterProvider, startup: ExitStack
) -> MeshTracerProvider:
    tracer = MeshTracerProvider(resource, meter)
    startup.callback(tracer.shutdown)
    with _pending(OTLPSpanExporter()) as exporter:
        tracer.add_span_processor(MeshSpans(exporter, meter_provider=meter))
    return tracer


def _configure_logging(
    resource: Resource, meter: MeterProvider, startup: ExitStack
) -> LoggerProvider:
    logger = LoggerProvider(
        resource=resource,
        meter_provider=meter,
        log_record_limits=LogRecordLimits(max_attribute_length=MAX_ATTRIBUTE_LENGTH),
    )
    startup.callback(logger.shutdown)
    with _pending(OTLPLogExporter()) as exporter:
        logger.add_log_record_processor(
            MeshLogProcessor(exporter, meter_provider=meter)
        )
    return logger
