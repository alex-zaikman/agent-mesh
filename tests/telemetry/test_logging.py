"""Stderr and the sanitized OTLP stream have independent thresholds."""

import json

import pytest

from agentmesh.telemetry import names
from tests.toolkit import loghost
from tests.toolkit.otlp import host_process, log_records, receiver


@pytest.mark.parametrize("first", ["local", "export"])
@pytest.mark.parametrize(
    ("local", "export", "stderr", "otlp"),
    [
        ("WARNING", "INFO", ["WARNING", "WARNING"], ["INFO", "WARN"]),
        ("DEBUG", "WARNING", ["DEBUG", "INFO", "WARNING", "WARNING"], ["WARN"]),
    ],
)
def test_log_levels(
    monkeypatch: pytest.MonkeyPatch,
    first: str,
    local: str,
    export: str,
    stderr: list[str],
    otlp: list[str],
) -> None:
    monkeypatch.setenv("AGENTMESH_LOG_LEVEL", local)
    monkeypatch.setenv("AGENTMESH_LOG_OTLP_LEVEL", export)
    monkeypatch.setenv("AGENTMESH_LOG_FORMAT", "json")
    with receiver() as peer:
        result = host_process(loghost.__name__, first, peer.url)
    lines = map(json.loads, result.stderr.splitlines())
    assert [line["level"] for line in lines if line["logger"] == names.SCOPE] == stderr
    records = log_records(peer.decode())
    assert [log.severity_text for log in records] == otlp
    assert "local only" not in str(records)
