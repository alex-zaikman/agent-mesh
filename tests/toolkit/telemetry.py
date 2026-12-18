"""Local OTLP peer and isolated recording providers."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from uuid import UUID

import pytest
from opentelemetry import metrics as api_metrics
from opentelemetry import trace
from opentelemetry.instrumentation.logging.handler import LoggingHandler
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
)
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceRequest,
)
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
)
from opentelemetry.sdk.logs import LoggerProvider, ReadableLogRecord
from opentelemetry.sdk.logs.export import (
    BatchLogRecordProcessor,
    InMemoryLogRecordExporter,
    LogRecordExportResult,
    SimpleLogRecordProcessor,
)
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from agentmesh.logs.events import ExportEvent, MeshLogs
from agentmesh.spawner.advisories import snapshots
from agentmesh.spawner.telemetry import MeshSpans
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names
from tests.toolkit.processes import HUNG_TEST_GUARD


@dataclass
class Capture:
    spans: InMemorySpanExporter = field(default_factory=InMemorySpanExporter)
    metrics: InMemoryMetricReader = field(default_factory=InMemoryMetricReader)
    logs: InMemoryLogRecordExporter = field(default_factory=InMemoryLogRecordExporter)

    @staticmethod
    def assert_child(child: ReadableSpan, parent: ReadableSpan) -> None:
        assert child.parent is not None and parent.context is not None
        assert child.parent.trace_id == parent.context.trace_id
        assert child.parent.span_id == parent.context.span_id

    def assert_absent(self, marker: str) -> None:
        for signal in (
            *self.spans.get_finished_spans(),
            *self.logs.get_finished_logs(),
            self.metrics.get_metrics_data(),
        ):
            assert signal is not None
            assert marker not in signal.to_json()

    def matching(self, name: str, identity: UUID | None = None) -> list[ReadableSpan]:
        return [
            span
            for span in self.spans.get_finished_spans()
            if span.name == name
            and (
                identity is None
                or (span.context and span.context.trace_id == identity.int)
            )
        ]

    async def ended(
        self, name: str, identity: UUID | None = None, count: int = 1
    ) -> list[ReadableSpan]:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            while len(found := self.matching(name, identity)) < count:
                await asyncio.sleep(0)
        return found

    def points(self, name: str) -> list[NumberDataPoint]:
        data = self.metrics.get_metrics_data()
        if not data:
            return []
        points = (
            point
            for r in data.resource_metrics
            for scope in r.scope_metrics
            for metric in scope.metrics
            if metric.name == name
            for point in metric.data.data_points
        )
        numbers = []
        for point in points:
            assert isinstance(point, NumberDataPoint)
            numbers.append(point)
        return numbers


@pytest.fixture
def recording(monkeypatch: pytest.MonkeyPatch) -> Generator[Capture]:
    capture = Capture()
    tracer = TracerProvider()
    meter = MeterProvider(metric_readers=[capture.metrics])
    logger = LoggerProvider()
    tracer.add_span_processor(SimpleSpanProcessor(capture.spans))
    logger.add_log_record_processor(SimpleLogRecordProcessor(capture.logs))
    # Global provider registration is write-once. Isolate API lookups per test.
    monkeypatch.setattr(trace, "get_tracer", tracer.get_tracer)
    monkeypatch.setattr(api_metrics, "get_meter", meter.get_meter)
    monkeypatch.setattr(api_metrics, "get_meter_provider", lambda: meter)
    handler = LoggingHandler(logger_provider=logger)
    handler.addFilter(MeshLogs(names.SCOPE))
    log = logging.getLogger(names.SCOPE)
    log.addHandler(handler)
    old = log.level
    log.setLevel(logging.INFO)
    instruments = (ot.counter, ot.active, ot.duration, snapshots)
    for instrument in instruments:
        instrument.cache_clear()
    try:
        yield capture
    finally:
        for instrument in instruments:
            instrument.cache_clear()
        log.removeHandler(handler)
        log.setLevel(old)
        tracer.shutdown()
        meter.shutdown()
        logger.shutdown()


@dataclass
class Receiver:
    url: str
    requests: list[tuple[str, bytes]] = field(default_factory=list)

    def decode(
        self,
    ) -> list[
        ExportTraceServiceRequest
        | ExportMetricsServiceRequest
        | ExportLogsServiceRequest
    ]:
        types = {
            "traces": ExportTraceServiceRequest,
            "metrics": ExportMetricsServiceRequest,
            "logs": ExportLogsServiceRequest,
        }
        return [
            types[path.split("/")[-1]].FromString(body) for path, body in self.requests
        ]


@contextmanager
def receiver() -> Generator[Receiver]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            peer.requests.append(
                (self.path, self.rfile.read(int(self.headers["Content-Length"])))
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/x-protobuf")
            self.end_headers()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        peer = Receiver(f"http://127.0.0.1:{server.server_port}")
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield peer
        finally:
            server.shutdown()
            thread.join()


def check_example(output: str, shared: Receiver, logs: Receiver | None = None) -> None:
    identity, exchange = output.splitlines()
    assert exchange == "hello → HELLO"
    paths = {path for path, _ in shared.requests}
    expected = {"/ingest/v1/traces", "/ingest/v1/metrics"}
    if logs:
        assert {path for path, _ in logs.requests} == {"/separate/logs"}
    else:
        expected.add("/ingest/v1/logs")
    assert paths == expected
    batches = shared.decode() + (logs.decode() if logs else [])
    spans = [
        span
        for b in batches
        for r in getattr(b, "resource_spans", ())
        for scope in r.scope_spans
        for span in scope.spans
    ]
    records = [
        log
        for b in batches
        for r in getattr(b, "resource_logs", ())
        for scope in r.scope_logs
        for log in scope.log_records
    ]
    delivery = [
        metric
        for b in batches
        for r in getattr(b, "resource_metrics", ())
        if any(
            a.key == "service.name" and a.value.string_value == "review-team"
            for a in r.resource.attributes
        )
        for scope in r.scope_metrics
        for metric in scope.metrics
        if metric.name == names.DELIVERIES
    ]
    assert any(
        s.trace_id.hex() == identity and s.name == names.TASK_START for s in spans
    )
    assert any(log.trace_id.hex() == identity for log in records)
    assert sum(point.as_int for m in delivery for point in m.sum.data_points) >= 2
    print(
        f"{identity} matched trace and log, {names.DELIVERIES} observed, paths {sorted(paths)}, split logs {logs is not None}"
    )


class Gate:
    """Stop the exporter after it removes the first batch from its queue."""

    def __init__(self) -> None:
        super().__init__()
        self.started = Event()
        self.release = Event()

    def wait(self) -> None:
        self.started.set()
        if not self.release.wait(HUNG_TEST_GUARD):
            raise TimeoutError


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
    options = {"meter_provider": meter, "max_export_batch_size": 1, "max_queue_size": 4}
    tracer = TracerProvider(meter_provider=meter)
    logger = LoggerProvider(meter_provider=meter)
    tracer.add_span_processor(MeshSpans(capture.spans, **options))
    logger.add_log_record_processor(BatchLogRecordProcessor(capture.logs, **options))

    def emit() -> None:
        tracer.get_tracer(names.SCOPE).start_span(names.TASK_START).end()
        logger.get_logger(names.SCOPE).emit(body=ExportEvent.MESH_OPENED.value)

    try:
        emit()
        assert spans.started.wait(HUNG_TEST_GUARD)
        assert logs.started.wait(HUNG_TEST_GUARD)
        yield capture, emit
    finally:
        spans.release.set()
        logs.release.set()
        tracer.shutdown()
        logger.shutdown()
        meter.shutdown()
