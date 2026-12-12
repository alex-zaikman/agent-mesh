"""Generated command sequences follow the daemon's single-use lifecycle."""

from __future__ import annotations

from typing import Literal

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from agentmesh.runtimes.errors import LifecycleError
from tests.toolkit.daemons import daemon_program
from tests.toolkit.processes import guard_process_test, is_running


class TestDaemonModel:
    @given(st.lists(st.sampled_from(["start", "wake", "stop"]), min_size=1, max_size=8))
    @settings(max_examples=30, deadline=None)
    @guard_process_test
    async def test_operations_follow_single_use_model(
        self, commands: list[str]
    ) -> None:
        async with daemon_program() as daemon:
            runtime = daemon.runtime()
            state: Literal["new", "ready", "closed"] = "new"
            pid = None
            turns = 0
            for command in commands:
                match (command, state):
                    case ("start", "new"):
                        task = daemon.task(runtime.start())
                        pid = int((await daemon.observe("started"))["pid"])
                        await daemon.command("ready")
                        await task
                        state = "ready"
                    case ("start", _):
                        with pytest.raises(LifecycleError):
                            await runtime.start()
                    case ("wake", "ready"):
                        turns += 1
                        payload = f"turn {turns}"
                        task = daemon.task(runtime.wake(payload))
                        await daemon.command("read")
                        assert await daemon.observe("turn") == {
                            "id": turns,
                            "count": turns,
                            "pid": pid,
                            "payload": payload,
                            "correlation_id": None,
                        }
                        await daemon.command("accepted")
                        await daemon.command("done")
                        await task
                    case ("wake", _):
                        with pytest.raises(LifecycleError):
                            await runtime.wake("rejected")
                    case ("stop", _):
                        await runtime.stop()
                        assert (await runtime.wait_closed()).requested
                        assert pid is None or not is_running(pid)
                        state = "closed"
