"""Capture mesh signals from in-memory providers."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Generator
from dataclasses import dataclass, field
from typing import ClassVar
from uuid import UUID

import pytest
from opentelemetry import metrics as api_metrics
from opentelemetry import trace
from opentelemetry.instrumentation.logging.handler import LoggingHandler
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import (
    InMemoryLogRecordExporter,
    SimpleLogRecordProcessor,
)
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from agentmesh.logs.events import MeshLogs
from agentmesh.spawner.advisories import snapshots
from agentmesh.telemetry import instruments, names
from tests.toolkit.processes import HUNG_TEST_GUARD


@dataclass
class Capture:
    # Pin customer-facing names independently of the production formatter.
    PROCESS_WORKER: ClassVar[str] = "process agent.worker"
    SEND_OWNER: ClassVar[str] = "send agent.owner"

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
    cached = (instruments.counter, instruments.active, instruments.duration, snapshots)
    for instrument in cached:
        instrument.cache_clear()
    try:
        yield capture
    finally:
        for instrument in cached:
            instrument.cache_clear()
        log.removeHandler(handler)
        log.setLevel(old)
        tracer.shutdown()
        meter.shutdown()
        logger.shutdown()
