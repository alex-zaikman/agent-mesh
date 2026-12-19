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
from opentelemetry.context import Context
from opentelemetry.instrumentation.logging.handler import LoggingHandler
from opentelemetry.logs import LogRecord
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import (
    InMemoryLogRecordExporter,
    SimpleLogRecordProcessor,
)
from opentelemetry.sdk.metrics import MeterProvider, TraceBasedExemplarFilter
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, NumberDataPoint
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF, ALWAYS_ON
from opentelemetry.util.types import Attributes

from agentmesh.contract.subjects import ConsumerEvent
from agentmesh.logs.events import ExportEvent, MeshLogs
from agentmesh.telemetry import names
from tests.toolkit.processes import HUNG_TEST_GUARD


class SpanRecorder(SimpleSpanProcessor):
    def __init__(self, exporter: InMemorySpanExporter, changed: asyncio.Event) -> None:
        super().__init__(exporter)
        self.changed = changed

    def on_end(self, span: ReadableSpan) -> None:
        super().on_end(span)
        self.changed.set()


class AdvisorySignals(TraceBasedExemplarFilter):
    """Wake the reader on advisory measurements without changing SDK sampling."""

    def __init__(self) -> None:
        self.changed = asyncio.Event()

    def should_sample(
        self,
        value: float,
        time_unix_nano: int,
        attributes: Attributes,
        context: Context,
    ) -> bool:
        if attributes and names.EVENT in attributes:
            self.changed.set()
        return super().should_sample(value, time_unix_nano, attributes, context)


@dataclass
class Capture:
    # Pin customer-facing names independently of the production formatter.
    PROCESS_WORKER: ClassVar[str] = "process agent.worker"
    SEND_OWNER: ClassVar[str] = "send agent.owner"

    spans: InMemorySpanExporter = field(default_factory=InMemorySpanExporter)
    metrics: InMemoryMetricReader = field(default_factory=InMemoryMetricReader)
    logs: InMemoryLogRecordExporter = field(default_factory=InMemoryLogRecordExporter)

    advisories: AdvisorySignals = field(default_factory=AdvisorySignals)
    span_changed: asyncio.Event = field(default_factory=asyncio.Event)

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

    def decision(self, operation: UUID) -> LogRecord:
        (decision,) = (
            entry.log_record
            for entry in self.logs.get_finished_logs()
            if entry.log_record.body == ExportEvent.CONVERSATION_DECISION
            and (entry.log_record.attributes or {}).get("operation_id")
            == str(operation)
        )
        return decision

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
            while True:
                self.span_changed.clear()
                found = self.matching(name, identity)
                if len(found) >= count:
                    return found
                await self.span_changed.wait()

    async def advisory_points(self, *expected: ConsumerEvent) -> list[NumberDataPoint]:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            while True:
                self.advisories.changed.clear()
                points = self.points(names.ADVISORIES)
                events = {(p.attributes or {}).get(names.EVENT) for p in points}
                if events.issuperset(expected):
                    return points
                await self.advisories.changed.wait()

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
            if not isinstance(point, NumberDataPoint):
                raise TypeError(f"{name} is not a numeric metric")
            numbers.append(point)
        return numbers


@pytest.fixture(params=[None, False, True], ids=["api-only", "unsampled", "sampled"])
def sampling_without_export(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> Generator[bool | None]:
    """Use the API alone or a real SDK without processors or exporters."""
    sampled = request.param
    if sampled is None:
        yield None
        return
    tracer = TracerProvider(sampler=ALWAYS_ON if sampled else ALWAYS_OFF)
    monkeypatch.setattr(trace, "get_tracer", tracer.get_tracer)
    try:
        yield sampled
    finally:
        tracer.shutdown()


@pytest.fixture
def recording(monkeypatch: pytest.MonkeyPatch) -> Generator[Capture]:
    capture = Capture()
    tracer = TracerProvider()
    meter = MeterProvider(
        metric_readers=[capture.metrics], exemplar_filter=capture.advisories
    )
    logger = LoggerProvider()
    tracer.add_span_processor(SpanRecorder(capture.spans, capture.span_changed))
    logger.add_log_record_processor(SimpleLogRecordProcessor(capture.logs))
    # Global provider registration is write-once. Isolate API lookups per test.
    monkeypatch.setattr(trace, "get_tracer", tracer.get_tracer)
    monkeypatch.setattr(api_metrics, "get_meter_provider", lambda: meter)
    handler = LoggingHandler(logger_provider=logger)
    handler.addFilter(MeshLogs(names.SCOPE))
    log = logging.getLogger(names.SCOPE)
    log.addHandler(handler)
    old = log.level
    log.setLevel(logging.INFO)
    try:
        yield capture
    finally:
        log.removeHandler(handler)
        log.setLevel(old)
        tracer.shutdown()
        meter.shutdown()
        logger.shutdown()
