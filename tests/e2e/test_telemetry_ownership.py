"""One telemetry configuration must own the whole exchange."""

import json
from uuid import UUID

import pytest

from agentmesh.logs.events import ExportEvent
from agentmesh.telemetry import names
from tests.toolkit import reconfigure
from tests.toolkit.otlp import (
    host_process,
    log_records,
    metrics_named,
    receiver,
    trace_spans,
)


def test_second_configuration_cannot_redirect_signals() -> None:
    with receiver() as first, receiver() as second:
        result = host_process(reconfigure.__name__, second.url, first.url)
    assert not second.requests
    identity = UUID(result.stdout.strip())
    batches = first.decode()
    (send,) = (
        span for span in trace_spans(batches) if span.name == "send agent.worker"
    )
    assert send.trace_id == identity.bytes
    assert any(
        span.parent_span_id == send.span_id and span.trace_id == send.trace_id
        for span in trace_spans(batches, names.DB_SCOPE)
    )
    assert any(
        log.body.string_value == ExportEvent.CONVERSATION_DECISION
        and (log.trace_id, log.span_id) == (send.trace_id, send.span_id)
        for log in log_records(batches)
    )
    counts = metrics_named(batches, names.SENT, service="original")
    assert counts
    for metric in counts:
        assert sum(point.as_int for point in metric.sum.data_points) == 1


@pytest.mark.parametrize("signal", ["logs", "metrics", "traces"])
def test_application_provider_prevents_partial_setup(signal: str) -> None:
    with receiver() as peer:
        host_process(reconfigure.__name__, signal, peer.url)
    assert not peer.requests


def test_invalid_batch_configuration_can_be_corrected_in_process() -> None:
    with receiver() as peer:
        host_process(reconfigure.__name__, "retry", peer.url)
    assert peer.paths == {"/v1/traces", "/v1/logs", "/v1/metrics"}
    assert metrics_named(peer.decode(), names.SENT, service="corrected")


def test_lifecycle_logs_export_the_local_operation_trace() -> None:
    with receiver() as peer:
        result = host_process(reconfigure.__name__, "lifecycle", peer.url)
    events = {
        ExportEvent.MESH_OPENING,
        ExportEvent.MESH_OPENED,
        ExportEvent.MESH_ENDED,
        ExportEvent.LAUNCH_STARTED,
        ExportEvent.LAUNCH_ENDED,
    }
    local = [
        (entry["message"], entry["trace_id"])
        for entry in map(json.loads, result.stderr.splitlines())
        if entry["message"] in events
    ]
    exported = [
        (record.body.string_value, record.trace_id.hex())
        for record in log_records(peer.decode())
        if record.body.string_value in events
    ]
    assert {event for event, _ in local} == events
    assert sorted(exported) == sorted(local)
