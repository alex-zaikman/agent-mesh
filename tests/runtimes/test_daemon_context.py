"""Context entry and exit follow the owned daemon's lifecycle."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.runtimes.errors import LifecycleError
from tests.toolkit.daemons import DaemonProgram
from tests.toolkit.processes import guard_process_test, is_running


class TestDaemonContext:
    @guard_process_test
    async def test_normal_exit_stops_the_ready_daemon(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime()
        entered = asyncio.Event()
        leave = asyncio.Event()

        async def session() -> None:
            async with runtime as running:
                assert running is runtime
                entered.set()
                await leave.wait()

        task = daemon.task(session())
        pid = int((await daemon.observe("started"))["pid"])
        assert not entered.is_set()
        await daemon.command("ready")
        await entered.wait()
        leave.set()
        await task

        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("late")

    @guard_process_test
    async def test_body_exception_survives_cleanup(self, daemon: DaemonProgram) -> None:
        runtime = daemon.runtime()

        async def session() -> None:
            async with runtime:
                raise RuntimeError("body failed")

        task = daemon.task(session())
        pid = int((await daemon.observe("started"))["pid"])
        await daemon.command("ready")
        with pytest.raises(RuntimeError, match="body failed"):
            await task

        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("late")

    @guard_process_test
    async def test_body_cancellation_reaps_the_active_child(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime()
        receipt = asyncio.Event()

        async def session() -> None:
            async with runtime:
                await runtime.wake("work", receipt=receipt)

        task = daemon.task(session())
        pid = int((await daemon.observe("started"))["pid"])
        await daemon.command("ready")
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command("accepted")
        await receipt.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("late")

    @guard_process_test
    async def test_body_cancellation_reaps_an_idle_child(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime()
        entered = asyncio.Event()

        async def session() -> None:
            async with runtime:
                entered.set()
                await asyncio.Event().wait()

        task = daemon.task(session())
        pid = int((await daemon.observe("started"))["pid"])
        await daemon.command("ready")
        await entered.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task
        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("late")
