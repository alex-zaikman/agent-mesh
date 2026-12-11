"""Daemon readiness, startup deadlines, and failed-start cleanup."""

from __future__ import annotations

import asyncio
import errno
import math
import socket
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from agentmesh.proc.child import spawn
from agentmesh.runtimes import launch
from agentmesh.runtimes.daemon import DaemonError, DaemonPhase, DaemonRuntime
from agentmesh.runtimes.errors import LaunchError, LifecycleError
from tests.toolkit.daemons import STARTUP_TIMEOUT, WAKE_TIMEOUT, DaemonProgram
from tests.toolkit.processes import guard_process_test, is_running


class TestDaemonStartup:
    @pytest.mark.parametrize("deadline", [0, -1, math.inf, math.nan])
    @pytest.mark.parametrize("which", ["startup_timeout", "wake_timeout"])
    def test_deadlines_must_be_finite_and_positive(
        self, deadline: float, which: str
    ) -> None:
        timeouts = {"startup_timeout": STARTUP_TIMEOUT, "wake_timeout": WAKE_TIMEOUT}
        timeouts[which] = deadline
        with pytest.raises(ValueError, match="finite and positive"):
            DaemonRuntime(["/agent"], {}, 0, **timeouts)

    @guard_process_test
    async def test_launch_failure_releases_both_sockets(
        self, daemon: DaemonProgram, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sockets: list[socket.socket] = []
        create_pair = socket.socketpair

        def track_pair(family: int) -> tuple[socket.socket, socket.socket]:
            pair = create_pair(family)
            sockets.extend(pair)
            return pair

        monkeypatch.setattr(socket, "socketpair", track_pair)
        runtime = daemon.runtime(executable=str(tmp_path / "missing"))
        with pytest.raises(LaunchError):
            await runtime.start()
        assert [endpoint.fileno() for endpoint in sockets] == [-1, -1]
        assert (await runtime.wait_closed()).phase is DaemonPhase.STARTUP

    @guard_process_test
    async def test_stream_setup_failure_closes_endpoint_and_reaps_child(
        self,
        daemon: DaemonProgram,
        stream_setup: tuple[asyncio.Future[socket.socket], asyncio.Future[None]],
    ) -> None:
        runtime = daemon.runtime()
        start = daemon.task(runtime.start())
        pid = int((await daemon.started(start))["pid"])
        entered, release = stream_setup
        endpoint = await entered
        release.set_exception(OSError("failed to register the socket"))
        with pytest.raises(DaemonError, match="startup: control channel failed"):
            await start
        assert endpoint.fileno() == -1
        assert not is_running(pid)

    @guard_process_test
    async def test_stream_setup_counts_toward_the_startup_deadline(
        self,
        daemon: DaemonProgram,
        stream_setup: tuple[asyncio.Future[socket.socket], asyncio.Future[None]],
        advance_deadline: Callable[[float], None],
    ) -> None:
        runtime = daemon.runtime()
        start = daemon.task(runtime.start())
        pid = int((await daemon.started(start))["pid"])
        entered, _ = stream_setup
        endpoint = await entered
        advance_deadline(STARTUP_TIMEOUT)
        with pytest.raises(DaemonError, match="startup: deadline expired"):
            await start
        assert endpoint.fileno() == -1
        assert not is_running(pid)

    @guard_process_test
    async def test_startup_deadline_includes_pending_process_handoff(
        self,
        daemon: DaemonProgram,
        advance_deadline: Callable[[float], None],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        handoff = asyncio.Event()

        async def hold_handoff() -> None:
            handoff.set()
            await asyncio.Event().wait()

        async def gated_spawn(
            *args: object, **kwargs: object
        ) -> asyncio.subprocess.Process:
            return await spawn(*args, **kwargs, handoff=hold_handoff)

        monkeypatch.setattr(launch, "spawn", gated_spawn)
        runtime = daemon.runtime()
        start = daemon.task(runtime.start())
        pid = int((await daemon.started(start))["pid"])
        await handoff.wait()
        advance_deadline(STARTUP_TIMEOUT)
        with pytest.raises(DaemonError, match="startup: deadline expired"):
            await start
        assert not is_running(pid)

    @guard_process_test
    async def test_invalid_exec_arguments_report_launch_failure(self) -> None:
        runtime = DaemonRuntime(
            [sys.executable, "\0private-argument"],
            {},
            0,
            startup_timeout=STARTUP_TIMEOUT,
            wake_timeout=WAKE_TIMEOUT,
        )
        with pytest.raises(LaunchError) as failure:
            await runtime.start()
        assert failure.value.errno == errno.EINVAL
        assert (await runtime.wait_closed()).reason == "launch failed"

    @guard_process_test
    async def test_host_socket_default_does_not_change_child_stdio(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime()
        original = socket.getdefaulttimeout()
        socket.setdefaulttimeout(1.0)
        try:
            start = daemon.task(runtime.start())
            assert (await daemon.started(start))["stdio_blocking"] == [True, True]
            await daemon.command("ready")
            await start
        finally:
            socket.setdefaulttimeout(original)

    @guard_process_test
    async def test_child_exit_before_readiness_retires_the_instance(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime()
        start = daemon.task(runtime.start())
        pid = int((await daemon.started(start))["pid"])
        await daemon.command("exit")
        with pytest.raises(DaemonError, match="startup"):
            await start
        assert not is_running(pid)
        assert not (await runtime.wait_closed()).requested
        with pytest.raises(LifecycleError):
            await runtime.start()

    @guard_process_test
    async def test_startup_cancellation_reaps_the_child(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime()
        start = daemon.task(runtime.start())
        pid = int((await daemon.started(start))["pid"])
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            await start
        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("late")

    @guard_process_test
    async def test_stop_wins_over_pending_readiness(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime()
        start = daemon.task(runtime.start())
        pid = int((await daemon.started(start))["pid"])
        await runtime.stop()
        with pytest.raises(LifecycleError, match="startup"):
            await start
        assert not is_running(pid)
        assert (await runtime.wait_closed()).requested
        with pytest.raises(LifecycleError):
            await runtime.wake("late")

    @guard_process_test
    async def test_silent_child_times_out_and_is_reaped(
        self, daemon: DaemonProgram, advance_deadline: Callable[[float], None]
    ) -> None:
        runtime = daemon.runtime()
        start = daemon.task(runtime.start())
        pid = int((await daemon.observe("started"))["pid"])
        advance_deadline(STARTUP_TIMEOUT)
        with pytest.raises(DaemonError, match="startup: deadline expired"):
            await start
        assert not is_running(pid)
