"""Stderr and the sanitized OTLP stream have independent thresholds."""

from collections import Counter

import pytest

from agentmesh.logs.events import ExportEvent
from agentmesh.telemetry import names
from tests.toolkit import loghost
from tests.toolkit.otlp import log_records, trace_spans

LOCAL_WARNINGS = [
    ("WARNING", ExportEvent.LAUNCH_FAILED),
    ("WARNING", loghost.LOCAL_ONLY),
]
EXPORTED_WARNINGS = [("WARN", ExportEvent.LAUNCH_FAILED)]


@pytest.mark.parametrize("first", ["local", "export"])
@pytest.mark.parametrize(
    ("local", "export", "stderr", "otlp"),
    [
        (
            "WARNING",
            "INFO",
            LOCAL_WARNINGS,
            [*EXPORTED_WARNINGS, ("INFO", ExportEvent.MESH_OPENED)],
        ),
        (
            "DEBUG",
            "WARNING",
            [
                *LOCAL_WARNINGS,
                ("DEBUG", ExportEvent.MESH_OPENING),
                ("INFO", ExportEvent.MESH_OPENED),
            ],
            EXPORTED_WARNINGS,
        ),
    ],
)
def test_log_levels(
    monkeypatch: pytest.MonkeyPatch,
    first: str,
    local: str,
    export: str,
    stderr: list[tuple[str, str]],
    otlp: list[tuple[str, str]],
) -> None:
    monkeypatch.setenv("AGENTMESH_LOG_LEVEL", local)
    monkeypatch.setenv("AGENTMESH_LOG_OTLP_LEVEL", export)
    monkeypatch.setenv("AGENTMESH_LOG_FORMAT", "json")
    lines, peer = loghost.capture(first)
    assert Counter((line["level"], line["message"]) for line in lines) == Counter(
        stderr
    )
    records = log_records(peer.decode())
    assert Counter(
        (log.severity_text, log.body.string_value) for log in records
    ) == Counter(otlp)


def test_export_preserves_context_and_removes_private_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("AGENTMESH_LOG_LEVEL", "WARNING")
    monkeypatch.setenv("AGENTMESH_LOG_OTLP_LEVEL", "WARNING")
    monkeypatch.setenv("AGENTMESH_LOG_FORMAT", "json")
    lines, peer = loghost.capture("local")
    (failure,) = (
        line for line in lines if line["message"] == ExportEvent.LAUNCH_FAILED
    )
    assert failure["payload"] == loghost.PRIVATE

    batches = peer.decode()
    (launch,) = (span for span in trace_spans(batches) if span.name == names.LAUNCH)
    assert (failure["trace_id"], failure["span_id"]) == (
        launch.trace_id.hex(),
        launch.span_id.hex(),
    )
    (warning,) = log_records(batches)
    assert warning.body.string_value == ExportEvent.LAUNCH_FAILED
    assert (warning.trace_id, warning.span_id) == (launch.trace_id, launch.span_id)
    (attempt,) = (a.value.int_value for a in warning.attributes if a.key == "attempt")
    assert attempt == failure["attempt"]
    assert all(loghost.PRIVATE.encode() not in body for _, body in peer.requests)
