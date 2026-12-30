"""Stop reaps a child, and a stopped child cannot block the deadline."""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from agentmesh.proc.child import signal_group, spawn, stop
from tests.toolkit.children import agent_program
from tests.toolkit.processes import (
    HUNG_TEST_GUARD,
    is_running,
    is_stopped,
    watchdog,
)


class TestStop:
    @pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGKILL])
    def test_group_leader_exited_before_termination(self, sig: signal.Signals) -> None:
        with subprocess.Popen(
            [sys.executable, "-c", "pass"], start_new_session=True
        ) as child:
            # Keep the exited leader in its group until after the signal.
            os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
            signal_group(child.pid, sig)
            assert child.wait() == 0

    @pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGKILL])
    def test_live_group_permission_error_propagates(
        self, sig: signal.Signals, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Our own children are normally signalable.
        def denied(pid: int, sig: int) -> None:
            raise PermissionError

        monkeypatch.setattr(os, "killpg", denied)
        with pytest.raises(PermissionError):
            signal_group(os.getpid(), sig)

    async def test_stopped_child_is_killed_after_the_deadline(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            program.set_mode("hold")
            process = await spawn(
                program.argv(),
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                env={},
            )
            pid = await program.started()
            with watchdog(pid) as watch:
                os.kill(pid, signal.SIGSTOP)
                while not await asyncio.to_thread(is_stopped, pid):
                    await asyncio.sleep(0)
                assert process.returncode is None
                progress = asyncio.Event()
                asyncio.get_running_loop().call_soon(progress.set)
                await progress.wait()
                assert process.returncode is None
                assert watch.fired is False
                observed: list[bool] = []

                def on_timeout() -> None:
                    observed.append(process.returncode is None)

                await stop(process, 0.0, on_timeout)

        assert observed == [True]
        assert process.returncode == -signal.SIGKILL
        assert not is_running(pid)
        assert watch.fired is False

    async def test_child_that_exits_is_reaped_without_a_forced_kill(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            program.set_mode("wait")
            process = await spawn(
                program.argv(),
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                env={},
            )
            pid = await program.started()
            forced: list[int] = []

            def on_timeout() -> None:
                forced.append(process.pid)

            await stop(process, 30.0, on_timeout)

        assert (forced, process.returncode, is_running(pid)) == (
            [],
            -signal.SIGTERM,
            False,
        )
