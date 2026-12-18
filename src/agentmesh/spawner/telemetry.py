"""Optional host-owned SDK setup. Configure once, before opening a mesh."""

from __future__ import annotations

from opentelemetry import logs, metrics, trace
from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.logging.handler import LoggingHandler
from opentelemetry.instrumentation.sqlalchemy.engine import EngineTracer
from opentelemetry.sdk.logs import LoggerProvider, LogRecordLimits
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.metrics import (
    Counter,
    Histogram,
    MeterProvider,
    ObservableGauge,
    UpDownCounter,
)
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, SpanLimits, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from agentmesh.database.connection import observe_engines
from agentmesh.logs.routing import attach_exporter
from agentmesh.settings.logs import LogSettings
from agentmesh.telemetry import names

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


class Connections:
    """Discard pool names, which can include host and database identifiers."""

    def __init__(self, meter: metrics.Meter) -> None:
        self.counter = meter.create_up_down_counter(names.DB_CONNECTIONS)

    def add(self, value: int, attributes: dict[str, str]) -> None:
        self.counter.add(value)


def configure_telemetry(
    *, service_name: str, log_settings: LogSettings | None = None
) -> None:
    """Install process providers with bounded OTLP/HTTP export."""
    chosen = log_settings or LogSettings()
    resource = Resource({names.SERVICE: service_name})
    meter = _configure_metrics(resource)
    tracer = _configure_tracing(resource, meter)
    _configure_logging(resource, meter, chosen.otlp_level)
    _observe_database(meter, tracer)


def _configure_metrics(resource: Resource) -> MeterProvider:
    reader = PeriodicExportingMetricReader(
        OTLPMetricExporter(),
        cardinality_limits={
            Counter: MAX_SERIES,
            Histogram: MAX_SERIES,
            UpDownCounter: MAX_SERIES,
            ObservableGauge: MAX_SERIES,
        },
    )
    meter = MeterProvider(resource=resource, metric_readers=[reader])
    metrics.set_meter_provider(meter)
    return meter


def _configure_tracing(resource: Resource, meter: MeterProvider) -> TracerProvider:
    tracer = TracerProvider(
        resource=resource,
        span_limits=SpanLimits(max_attribute_length=MAX_ATTRIBUTE_LENGTH),
        meter_provider=meter,
    )
    tracer.add_span_processor(MeshSpans(OTLPSpanExporter(), meter_provider=meter))
    trace.set_tracer_provider(tracer)
    return tracer


def _configure_logging(resource: Resource, meter: MeterProvider, level: int) -> None:
    logger = LoggerProvider(
        resource=resource,
        meter_provider=meter,
        log_record_limits=LogRecordLimits(max_attribute_length=MAX_ATTRIBUTE_LENGTH),
    )
    logger.add_log_record_processor(
        BatchLogRecordProcessor(OTLPLogExporter(), meter_provider=meter)
    )
    logs.set_logger_provider(logger)
    attach_exporter(LoggingHandler(logger_provider=logger), level)


def _observe_database(meter: MeterProvider, tracer: TracerProvider) -> None:
    connections = Connections(meter.get_meter(names.DB_SCOPE))
    observe_engines(
        lambda engine: EngineTracer(
            tracer.get_tracer(names.DB_SCOPE), engine, connections
        )
    )
