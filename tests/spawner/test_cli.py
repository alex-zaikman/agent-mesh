"""Offline demo startup."""

from pathlib import Path

import pytest

from agentmesh.broker.installer import managed_path
from tests.toolkit.binary import NATS_SERVER
from tests.toolkit.executables import StandIn
from tests.toolkit.installation import command, interrupt_demo
from tests.toolkit.processes import is_running


def test_external_broker(tmp_path: Path) -> None:
    result = command(tmp_path, "demo", "--nats-server", str(NATS_SERVER))
    assert (result.returncode, result.stdout) == (0, "hello → HELLO\n"), result.stderr


def test_missing_install(tmp_path: Path) -> None:
    result = command(tmp_path, "demo")
    assert result.returncode == 1
    assert "agent-mesh setup" in result.stderr


def test_managed_symlink_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    path = managed_path()
    path.parent.mkdir(parents=True)
    path.symlink_to(NATS_SERVER)
    result = command(tmp_path, "demo")
    assert result.returncode == 1
    assert "agent-mesh setup" in result.stderr


async def test_interrupted_demo_reaps_server(idle_executable: StandIn) -> None:
    code, pid = await interrupt_demo(idle_executable)
    assert (code, is_running(pid)) == (130, False)
