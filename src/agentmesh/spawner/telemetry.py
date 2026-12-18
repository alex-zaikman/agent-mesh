"""Optional host-owned SDK setup. Configure once, before opening a mesh."""

from __future__ import annotations

import logging
from uuid import UUID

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
from agentmesh.telemetry import names

MAX_SERIES = 256
MAX_ATTRIBUTE_LENGTH = 256
DB_SCOPE = "agentmesh.database"
SAFE_EVENTS = frozenset(
    {
        "conversation decision",
        "task summary",
        "runtime wake",
        "delivery decision",
        "launch started",
        "launch ended",
        "launch failed",
        "mesh opened",
        "mesh opening",
        "mesh ended",
    }
)


class MeshLogs(logging.Filter):
    """Translate only known event names and typed mesh fields."""

    def filter(self, record: logging.LogRecord) -> bool | logging.LogRecord:
        event = record.msg
        if event == "%s" and isinstance(record.args, tuple) and len(record.args) == 1:
            event = record.args[0]
        if not isinstance(event, str) or event not in SAFE_EVENTS:
            return False
        clean = logging.LogRecord(names.SCOPE, record.levelno, "", 0, event, (), None)
        for key in (
            "task_id",
            "operation_id",
            "message_id",
            "launch_id",
            "attempt",
            "turns",
            "retries",
            "wakes",
        ):
            value = vars(record).get(key)
            if key.endswith("_id") and isinstance(value, (UUID, str)):
                try:
                    setattr(clean, key, str(UUID(str(value))))
                except ValueError:
                    continue
            elif isinstance(value, int):
                setattr(clean, key, value)
        return clean


class MeshSpans(BatchSpanProcessor):
    def on_end(self, span: ReadableSpan) -> None:
        scope = span.instrumentation_scope
        if not scope or scope.name not in (names.SCOPE, DB_SCOPE):
            return
        if scope.name == DB_SCOPE:
            attrs = span.attributes or {}
            vendor = attrs.get("db.system") or attrs.get("db.system.name")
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
                "db.system": str(vendor)
                if vendor in ("postgresql", "sqlite")
                else "other"
            }
            if span.status.status_code == trace.StatusCode.ERROR:
                safe[names.ERROR] = "database"
            span = ReadableSpan(
                operation,
                context=span.context,
                parent=span.parent,
                resource=span.resource,
                attributes=safe,
                kind=span.kind,
                status=trace.Status(span.status.status_code),
                start_time=span.start_time,
                end_time=span.end_time,
                instrumentation_scope=scope,
            )
        super().on_end(span)


class Connections:
    """Discard pool names, which can include host and database identifiers."""

    def __init__(self, meter: metrics.Meter):
        self.counter = meter.create_up_down_counter("db.client.connection.count")

    def add(self, value: int, attributes: dict[str, str]) -> None:
        self.counter.add(value)


def configure_telemetry(*, service_name: str) -> None:
    """Install process providers with bounded OTLP/HTTP export."""
    resource = Resource({"service.name": service_name})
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
    tracer = TracerProvider(
        resource=resource,
        span_limits=SpanLimits(max_attribute_length=MAX_ATTRIBUTE_LENGTH),
        meter_provider=meter,
    )
    tracer.add_span_processor(MeshSpans(OTLPSpanExporter(), meter_provider=meter))
    trace.set_tracer_provider(tracer)
    logger = LoggerProvider(
        resource=resource,
        meter_provider=meter,
        log_record_limits=LogRecordLimits(max_attribute_length=MAX_ATTRIBUTE_LENGTH),
    )
    logger.add_log_record_processor(
        BatchLogRecordProcessor(OTLPLogExporter(), meter_provider=meter)
    )
    logs.set_logger_provider(logger)
    handler = LoggingHandler(logger_provider=logger)
    handler.addFilter(MeshLogs())
    mesh_logger = logging.getLogger(names.SCOPE)
    mesh_logger.addHandler(handler)
    mesh_logger.setLevel(logging.INFO)
    connections = Connections(meter.get_meter(DB_SCOPE))
    observe_engines(
        lambda engine: EngineTracer(tracer.get_tracer(DB_SCOPE), engine, connections)
    )
