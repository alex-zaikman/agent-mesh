"""A Codex guest launch names the provider URL and the variable its shim needs."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tachles.contract.relay import OPENAI_LOOPBACK_PORT, SOCKET_ENV
from tachles.spawner.placement import prepare_member
from tests.toolkit.placements import codex_settings


class TestGuestLaunch:
    @pytest.mark.usefixtures("failing_docker")
    @pytest.mark.parametrize(
        ("setting", "expected"),
        [
            # Codex appends /responses, and the provider serves it under /v1.
            ("openai_base_url", f"http://127.0.0.1:{OPENAI_LOOPBACK_PORT}/v1"),
            # Codex hands an MCP server only the variables named here.
            ("mcp_servers.mesh.env_vars", json.dumps([SOCKET_ENV])),
        ],
    )
    async def test_codex_launch_reaches_the_provider_and_the_mesh(
        self, tmp_path: Path, setting: str, expected: str
    ) -> None:
        store = tmp_path / "factory"
        # The launch is recorded before the disk build, which has no builder here.
        with pytest.raises(RuntimeError, match="docker could not build"):
            await prepare_member("developer", "codex", store, "reverse", ())
        assert codex_settings(store, "developer")[setting] == expected
