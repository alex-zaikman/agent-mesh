"""Use SDK diagnostics to distinguish dropped and rejected batches."""

from opentelemetry.proto.trace.v1.trace_pb2 import Status

from agentmesh.spawner.telemetry import MAX_SERIES
from agentmesh.telemetry import names
from tests.toolkit.otelhost import churn, failed_queries, run_host
from tests.toolkit.otlp import receiver
from tests.toolkit.pressure import blocked_batches


def test_batch_pressure(monkeypatch):
    monkeypatch.setenv("OTEL_PYTHON_SDK_INTERNAL_METRICS_ENABLED", "true")
    with blocked_batches() as (capture, emit):
        for _ in range(32):
            emit()
        for signal in ("span", "log"):
            points = capture.points(f"otel.sdk.processor.{signal}.processed")
            dropped = sum(
                p.value
                for p in points
                if p.attributes and p.attributes.get(names.ERROR) == "queue_full"
            )
            assert dropped == 28
    assert len(capture.spans.get_finished_spans()) == 5
    assert len(capture.logs.get_finished_logs()) == 5


def test_agent_churn_plateaus():
    with receiver() as peer:
        run_host(churn, peer.url)
    batches = [
        metric.sum.data_points
        for batch in peer.decode()
        for resource in getattr(batch, "resource_metrics", ())
        for scope in resource.scope_metrics
        for metric in scope.metrics
        if metric.name == names.SENT
    ]
    assert [
        (
            len(points),
            sum(
                p.as_int
                for p in points
                if any(
                    a.key == "otel.metric.overflow" and a.value.bool_value
                    for a in p.attributes
                )
            ),
        )
        for points in batches[:2]
    ] == [(MAX_SERIES + 1, MAX_SERIES), (MAX_SERIES + 1, 3 * MAX_SERIES)]


def test_owned_query_errors_are_sanitized() -> None:
    with receiver() as peer:
        first, second, borrowed = run_host(failed_queries, peer.url)
    batches = peer.decode()
    assert "private_" not in str(batches)
    failures = [
        (span.parent_span_id.hex(), span.name)
        for batch in batches
        for resource in getattr(batch, "resource_spans", ())
        for scope in resource.scope_spans
        for span in scope.spans
        if span.status.code == Status.STATUS_CODE_ERROR
    ]
    assert failures == [(first, "SELECT"), (second, "SELECT")]
    assert borrowed not in (first, second)
