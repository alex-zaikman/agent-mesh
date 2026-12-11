"""Daemon readiness, startup deadlines, and failed-start cleanup."""

from __future__ import annotations

import asyncio
import math
import socket
from collections.abc import Callable
from pathlib import Path

import pytest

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
        self, daemon: DaemonProgram, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        runtime = daemon.runtime()
        pid = daemon.task(daemon.observe("started"))
        endpoints: list[socket.socket] = []
        loop = asyncio.get_running_loop()
        connect = loop.create_connection

        async def refuse_socket(*args: object, **kwargs: object) -> object:
            endpoint = kwargs.get("sock")
            if (
                isinstance(endpoint, socket.socket)
                and endpoint.family == socket.AF_UNIX
            ):
                endpoints.append(endpoint)
                await pid
                raise OSError("failed to register the socket")
            return await connect(*args, **kwargs)

        monkeypatch.setattr(loop, "create_connection", refuse_socket)
        with pytest.raises(DaemonError, match="startup: control channel failed"):
            await runtime.start()
        assert [endpoint.fileno() for endpoint in endpoints] == [-1]
        assert not is_running(int((await pid)["pid"]))

    @pytest.mark.parametrize("action", ["exit", "cancel", "stop"])
    @guard_process_test
    async def test_startup_failure_retires_the_instance(
        self, daemon: DaemonProgram, action: str
    ) -> None:
        runtime = daemon.runtime()
        start = daemon.task(runtime.start())
        pid = int((await daemon.observe("started"))["pid"])
        match action:
            case "exit":
                await daemon.command("exit")
                with pytest.raises(DaemonError, match="startup"):
                    await start
            case "cancel":
                start.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await start
            case "stop":
                await runtime.stop()
                with pytest.raises(LifecycleError, match="startup"):
                    await start
        assert not is_running(pid)
        assert (await runtime.wait_closed()).requested == (action == "stop")
        with pytest.raises(LifecycleError):
            await runtime.start()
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
