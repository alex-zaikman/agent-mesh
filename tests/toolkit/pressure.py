"""Hold exporter batches to reproduce a full queue."""

from __future__ import annotations

from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from threading import Event

from opentelemetry.sdk.logs import LoggerProvider, ReadableLogRecord
from opentelemetry.sdk.logs.export import (
    BatchLogRecordProcessor,
    InMemoryLogRecordExporter,
    LogRecordExportResult,
)
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from agentmesh.logs.events import ExportEvent
from agentmesh.spawner.telemetry import MeshSpans
from agentmesh.telemetry import names
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.telemetry import Capture

QUEUE_CAPACITY = 4


class Gate:
    """Stop the exporter after it removes the first batch from its queue."""

    def __init__(self) -> None:
        super().__init__()
        self.started = Event()
        self.release = Event()

    def wait(self) -> None:
        self.started.set()
        self.release.wait()


class HeldSpans(Gate, InMemorySpanExporter):
    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        self.wait()
        return super().export(spans)


class HeldLogs(Gate, InMemoryLogRecordExporter):
    def export(self, batch: Sequence[ReadableLogRecord]) -> LogRecordExportResult:
        self.wait()
        return super().export(batch)


@contextmanager
def blocked_batches() -> Generator[tuple[Capture, Callable[[], None]]]:
    spans, logs = HeldSpans(), HeldLogs()
    capture = Capture(spans=spans, logs=logs)
    meter = MeterProvider(metric_readers=[capture.metrics])
    options = {
        "meter_provider": meter,
        "max_export_batch_size": 1,
        "max_queue_size": QUEUE_CAPACITY,
    }
    tracer = TracerProvider(meter_provider=meter)
    logger = LoggerProvider(meter_provider=meter)
    tracer.add_span_processor(MeshSpans(capture.spans, **options))
    logger.add_log_record_processor(BatchLogRecordProcessor(capture.logs, **options))

    def emit() -> None:
        tracer.get_tracer(names.SCOPE).start_span(names.TASK_START).end()
        logger.get_logger(names.SCOPE).emit(body=ExportEvent.MESH_OPENED.value)

    try:
        emit()
        for exporter in (spans, logs):
            if not exporter.started.wait(HUNG_TEST_GUARD):
                raise TimeoutError(f"{type(exporter).__name__} did not start")
        yield capture, emit
    finally:
        spans.release.set()
        logs.release.set()
        tracer.shutdown()
        logger.shutdown()
        meter.shutdown()
