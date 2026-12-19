"""Observe loss under backpressure and aggregation under agent churn."""

from __future__ import annotations

import pytest

from agentmesh.spawner.telemetry import MAX_SERIES
from agentmesh.telemetry import names
from tests.toolkit.otelhost import churn, mixed_metrics, run_host
from tests.toolkit.otlp import metrics_named, receiver
from tests.toolkit.pressure import QUEUE_CAPACITY, blocked_batches


def test_batch_pressure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OTEL_PYTHON_SDK_INTERNAL_METRICS_ENABLED", "true")
    submitted = 2 * QUEUE_CAPACITY
    dropped = {}
    with blocked_batches() as (capture, emit):
        for _ in range(submitted):
            emit()
        for signal in ("span", "log"):
            points = capture.points(f"otel.sdk.processor.{signal}.processed")
            dropped[signal] = sum(
                p.value
                for p in points
                if p.attributes and p.attributes.get(names.ERROR) == "queue_full"
            )
    for signal, exported in (
        ("span", capture.spans.get_finished_spans()),
        ("log", capture.logs.get_finished_logs()),
    ):
        # The first batch was already in flight when we filled the queue.
        assert len(exported) == 1 + QUEUE_CAPACITY
        assert dropped[signal] + len(exported) == 1 + submitted


def test_agent_churn_plateaus() -> None:
    with receiver() as peer:
        first, second = run_host(churn, peer.url)
    assert MAX_SERIES < first < second
    overflow_by_total = {}
    for metric in metrics_named(peer.decode(), names.SENT):
        points = metric.sum.data_points
        ordinary = 0
        overflow = 0
        for point in points:
            if any(
                a.key == "otel.metric.overflow" and a.value.bool_value
                for a in point.attributes
            ):
                overflow += point.as_int
                continue
            labels = {a.key: a.value.string_value for a in point.attributes}
            assert labels[names.RECIPIENT] == names.SUBJECT
            assert point.as_int == 1
            ordinary += 1
        assert ordinary <= MAX_SERIES
        overflow_by_total[ordinary + overflow] = overflow
    for total in (first, second):
        assert overflow_by_total[total] == total - MAX_SERIES


def test_export_keeps_mesh_and_sdk_metrics_only() -> None:
    with receiver() as peer:
        application_metric, payload = run_host(mixed_metrics, peer.url)
    batches = peer.decode()
    assert metrics_named(batches, names.SENT)
    assert metrics_named(batches, "otel.sdk.processor.span.processed")
    assert not metrics_named(batches, application_metric)
    assert all(payload.encode() not in body for _, body in peer.requests)
