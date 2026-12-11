"""Cancelling a launch after the child exists reaps it before the error returns."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentmesh.proc.child import spawn
from tests.toolkit.children import agent_program
from tests.toolkit.processes import HUNG_TEST_GUARD, is_running


class TestHandoff:
    async def test_cancelled_handoff_reaps_the_child_before_returning(
        self, tmp_path: Path
    ) -> None:
        entered = asyncio.Event()
        hold = asyncio.Event()

        async def gate() -> None:
            entered.set()
            await hold.wait()

        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            program.set_mode("flood")
            task = asyncio.create_task(
                spawn(
                    program.argv(),
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL,
                    handoff=gate,
                )
            )
            await entered.wait()
            pid = await program.started()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert not is_running(pid)
