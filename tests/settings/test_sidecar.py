"""Read and validate the trusted sidecar's queue limits."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from tachles.contract.protocol import MAX_FRAME_BYTES
from tachles.settings.sidecar import SidecarSettings


class TestSidecarSettings:
    def test_defaults_match_the_sidecar_queue_budgets(self) -> None:
        assert SidecarSettings().model_dump() == {
            "inbox_capacity": 32,
            "state_handles": 8,
            "state_mesh_handles": 64,
            "state_spool_bytes": 256 << 20,
            "state_mesh_spool_bytes": 1 << 30,
            "state_idle_timeout": 60,
            "socket_queue_bytes": MAX_FRAME_BYTES,
            "startup_timeout": 60,
            "turn_timeout": 300,
            "reply_required": False,
            "shutdown_timeout": 30,
            "ack_wait": 30,
            "max_deliver": 5,
            "retry_delays": (1, 5, 30, 60),
            "stream_max_bytes": 1 << 30,
            "durable_roots": ("agent",),
        }

    def test_explicit_values_override_the_host_environment(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(SidecarSettings.env_var("inbox_capacity"), "3")
        monkeypatch.setenv(
            SidecarSettings.env_var("socket_queue_bytes"), str(2 * MAX_FRAME_BYTES)
        )
        monkeypatch.setenv(SidecarSettings.env_var("retry_delays"), "[0.5, 1]")
        configured = SidecarSettings()
        assert configured.inbox_capacity == 3
        assert configured.socket_queue_bytes == 2 * MAX_FRAME_BYTES
        assert configured.retry_delays == (0.5, 1)
        overrides = SidecarSettings(
            inbox_capacity=1, socket_queue_bytes=MAX_FRAME_BYTES, retry_delays=(2,)
        )
        assert overrides.inbox_capacity == 1
        assert overrides.socket_queue_bytes == MAX_FRAME_BYTES
        assert overrides.retry_delays == (2,)

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("max_deliver", "0"),
            ("ack_wait", "inf"),
            ("retry_delays", "[]"),
            ("durable_roots", '["agent","agent"]'),
            ("durable_roots", '["agent","jobs.>"]'),
            ("stream_max_bytes", "1"),
            ("inbox_capacity", "0"),
            ("socket_queue_bytes", str(MAX_FRAME_BYTES - 1)),
        ],
    )
    def test_rejects_queue_limits_below_the_minimum(
        self, monkeypatch: pytest.MonkeyPatch, field: str, value: str
    ) -> None:
        monkeypatch.setenv(SidecarSettings.env_var(field), value)
        with pytest.raises(ValidationError) as error:
            SidecarSettings()
        assert [item["loc"] for item in error.value.errors()] == [(field,)]
