"""The VM owner needs explicit authorization before spawning a child."""

from __future__ import annotations

import socket
from pathlib import Path

import pytest

from agentmesh.runtimes.vm_owner import LAUNCH, Outcome, supervise


class TestLaunchAuthorization:
    @pytest.mark.parametrize("message", [b"", b"?"])
    def test_missing_or_invalid_authorization_never_launches(
        self, tmp_path: Path, message: bytes
    ) -> None:
        marker = tmp_path / "started"
        host, owner = socket.socketpair()
        with host, owner:
            host.sendall(message)
            host.shutdown(socket.SHUT_WR)
            assert supervise(owner, ["touch", str(marker)]) == Outcome.ABSENT
        assert not marker.exists()

    def test_authorized_child_runs_and_exits(self, tmp_path: Path) -> None:
        marker = tmp_path / "started"
        host, owner = socket.socketpair()
        with host, owner:
            host.sendall(LAUNCH)
            assert supervise(owner, ["touch", str(marker)]) == Outcome.EXITED
        assert marker.is_file()

    def test_missing_executable_has_no_child(self, tmp_path: Path) -> None:
        host, owner = socket.socketpair()
        with host, owner:
            host.sendall(LAUNCH)
            assert supervise(owner, [str(tmp_path / "missing")]) == Outcome.ABSENT
