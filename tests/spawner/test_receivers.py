"""Keep host and agent export destinations separate during harness preparation."""

from dataclasses import replace
from pathlib import Path

import pytest

from agentmesh.spawner import SpawnContract
from agentmesh.spawner.harness import prepare
from tests.toolkit.harnesses import Harnesses


@pytest.mark.parametrize(
    ("settings", "agent"),
    [
        ({}, "http://localhost:4318"),
        ({}, "http://127.0.0.1:4318"),
        ({}, "http://[::1]:4318"),
        ({"OTEL_EXPORTER_OTLP_ENDPOINT": "https://collector"}, "https://collector:443"),
        (
            {"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": "http://collector:80/v1/logs"},
            "http://collector",
        ),
    ],
)
def test_agent_cannot_share_host_receiver(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    settings: dict[str, str],
    agent: str,
) -> None:
    for key in ("ENDPOINT", "LOGS_ENDPOINT", "METRICS_ENDPOINT", "TRACES_ENDPOINT"):
        monkeypatch.delenv(f"OTEL_EXPORTER_OTLP_{key}", raising=False)
    for key, value in settings.items():
        monkeypatch.setenv(key, value)
    config = replace(
        Harnesses(tmp_path).config("worker"), agent_telemetry_endpoint=agent
    )
    contract = SpawnContract("worker", ["owner"])
    with pytest.raises(ValueError, match="separate agent telemetry"):
        prepare(contract, "claude", config, None, None, None)
    distinct = replace(config, agent_telemetry_endpoint="https://other.example")
    prepare(contract, "claude", distinct, None, None, None)
