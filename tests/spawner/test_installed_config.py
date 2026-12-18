"""An installed harness CLI is found on PATH and kept under one home."""

from __future__ import annotations

from pathlib import Path

import pytest

from agentmesh.spawner import HarnessConfig, installed_config
from tests.toolkit.harnesses import Harnesses


def test_the_cli_on_path_runs_with_its_workspace_and_state_under_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clients = Harnesses(tmp_path)
    monkeypatch.setenv("PATH", clients.path_with(codex=clients.binary))
    home = tmp_path / "developer"

    assert installed_config("codex", home, role="Write code.") == HarnessConfig(
        executable=clients.binary.resolve(),
        shim=clients.shim,
        role="Write code.",
        workspace=home.resolve() / "work",
        state_dir=home.resolve() / "state",
        env={},
    )


def test_a_cli_missing_from_path_names_the_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PATH", str(tmp_path))

    with pytest.raises(FileNotFoundError, match="cursor-agent is not on PATH"):
        installed_config("cursor", tmp_path / "developer", role="Write code.")
