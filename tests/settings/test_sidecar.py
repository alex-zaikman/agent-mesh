"""Read and validate the trusted sidecar's queue limits."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.settings.sidecar import SidecarSettings


class TestSidecarSettings:
    def test_defaults_match_the_sidecar_queue_budgets(self) -> None:
        assert SidecarSettings().model_dump() == {
            "inbox_capacity": 32,
            "socket_queue_bytes": MAX_FRAME_BYTES,
            "startup_timeout": 60,
            "turn_timeout": 300,
            "shutdown_timeout": 30,
        }

    def test_explicit_values_override_the_host_environment(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(SidecarSettings.env_var("inbox_capacity"), "3")
        monkeypatch.setenv(
            SidecarSettings.env_var("socket_queue_bytes"), str(2 * MAX_FRAME_BYTES)
        )
        assert SidecarSettings().model_dump() == {
            "inbox_capacity": 3,
            "socket_queue_bytes": 2 * MAX_FRAME_BYTES,
            "startup_timeout": 60,
            "turn_timeout": 300,
            "shutdown_timeout": 30,
        }
        assert SidecarSettings(
            inbox_capacity=1, socket_queue_bytes=MAX_FRAME_BYTES
        ).model_dump() == {
            "inbox_capacity": 1,
            "socket_queue_bytes": MAX_FRAME_BYTES,
            "startup_timeout": 60,
            "turn_timeout": 300,
            "shutdown_timeout": 30,
        }

    @pytest.mark.parametrize(
        ("field", "value"),
        [("inbox_capacity", "0"), ("socket_queue_bytes", str(MAX_FRAME_BYTES - 1))],
    )
    def test_rejects_queue_limits_below_the_minimum(
        self, monkeypatch: pytest.MonkeyPatch, field: str, value: str
    ) -> None:
        monkeypatch.setenv(SidecarSettings.env_var(field), value)
        with pytest.raises(ValidationError) as error:
            SidecarSettings()
        assert [item["loc"] for item in error.value.errors()] == [(field,)]
