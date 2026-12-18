"""One telemetry configuration must own the whole exchange."""

import pytest

from agentmesh.telemetry import names
from tests.toolkit import reconfigure
from tests.toolkit.otlp import host_process, log_records, receiver


def test_second_configuration_cannot_redirect_signals() -> None:
    with receiver() as first, receiver() as second:
        result = host_process(reconfigure.__name__, second.url, first.url)
    assert not second.requests
    assert result.stdout.strip() == "rejected"
    batches = first.decode()
    spans = {
        span.name: span
        for batch in batches
        for resource in getattr(batch, "resource_spans", ())
        for scope in resource.scope_spans
        for span in scope.spans
    }
    parent = spans[names.TASK_START]
    assert spans["SELECT"].parent_span_id == parent.span_id
    assert spans["SELECT"].trace_id == parent.trace_id
    (log,) = log_records(batches)
    assert log.span_id == parent.span_id
    assert any(
        metric.name == names.SENT
        for batch in batches
        for resource in getattr(batch, "resource_metrics", ())
        for scope in resource.scope_metrics
        for metric in scope.metrics
    )


@pytest.mark.parametrize("signal", ["logs", "metrics", "traces"])
def test_application_provider_prevents_partial_setup(signal: str) -> None:
    with receiver() as peer:
        result = host_process(reconfigure.__name__, signal, peer.url)
    assert result.stdout.strip() == "rejected"
    assert not peer.requests
