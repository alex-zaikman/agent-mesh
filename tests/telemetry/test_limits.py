"""Use SDK diagnostics to distinguish dropped and rejected batches."""

from opentelemetry.sdk.metrics import Counter, MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from agentmesh.spawner.telemetry import MAX_SERIES
from agentmesh.telemetry import names
from tests.toolkit.telemetry import Capture, blocked_batches


def test_batch_pressure(monkeypatch):
    monkeypatch.setenv("OTEL_PYTHON_SDK_INTERNAL_METRICS_ENABLED", "true")
    with blocked_batches() as (capture, emit):
        for _ in range(32):
            emit()
        for signal in ("span", "log"):
            points = capture.points(f"otel.sdk.processor.{signal}.processed")
            dropped = sum(
                p.value for p in points if p.attributes.get(names.ERROR) == "queue_full"
            )
            assert dropped == 28
    assert len(capture.spans.get_finished_spans()) == 5
    assert len(capture.logs.get_finished_logs()) == 5


def test_agent_churn_plateaus():
    reader = InMemoryMetricReader(cardinality_limits={Counter: MAX_SERIES})
    meter = MeterProvider(metric_readers=[reader])
    capture = Capture(metrics=reader)
    try:
        counter = meter.get_meter(names.SCOPE).create_counter(names.SENT)
        for turn in range(2):
            for i in range(MAX_SERIES * 2):
                counter.add(1, {names.SENDER: f"agent-{turn}-{i}"})
            points = capture.points(names.SENT)
            assert len(points) == MAX_SERIES + 1
            assert (
                sum(p.value for p in points if p.attributes.get("otel.metric.overflow"))
                == (2 * turn + 1) * MAX_SERIES
            )
    finally:
        meter.shutdown()
