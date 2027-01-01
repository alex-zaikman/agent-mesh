"""The VM owner needs explicit authorization before spawning a child."""

from __future__ import annotations

import asyncio
import socket
from pathlib import Path

import pytest

from tachles.runtimes.vm_owner import LAUNCH, Outcome, supervise
from tests.toolkit.children import agent_program
from tests.toolkit.processes import HUNG_TEST_GUARD, is_running


class TestLaunchAuthorization:
    async def test_control_eof_reaps_the_running_child(self, tmp_path: Path) -> None:
        host, owner = socket.socketpair()
        async with agent_program(tmp_path) as program, asyncio.timeout(HUNG_TEST_GUARD):
            program.set_mode("hold")
            with host, owner:
                host.sendall(LAUNCH)
                supervising = asyncio.create_task(
                    asyncio.to_thread(supervise, owner, program.argv())
                )
                try:
                    pid = await program.started()
                    assert is_running(pid)
                finally:
                    host.close()
                    outcome = await supervising
                assert outcome == Outcome.EXITED
                assert not is_running(pid)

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
