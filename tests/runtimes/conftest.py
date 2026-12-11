"""Fixtures for the real daemon scenarios."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import AsyncIterator, Callable

import pytest

from agentmesh.runtimes.daemon import DaemonRuntime
from tests.toolkit.daemons import DaemonProgram, daemon_program
from tests.toolkit.processes import guard_process_test


@pytest.fixture
async def daemon() -> AsyncIterator[DaemonProgram]:
    async with daemon_program() as program:
        yield program


@pytest.fixture
async def advance_deadline(monkeypatch: pytest.MonkeyPatch) -> Callable[[float], None]:
    loop = asyncio.get_running_loop()
    time = [loop.time()]
    monkeypatch.setattr(loop, "time", lambda: time[0])

    def advance(seconds: float) -> None:
        time[0] += seconds

    return advance


@pytest.fixture
@guard_process_test
async def ready_daemon(daemon: DaemonProgram) -> tuple[DaemonRuntime, int]:
    runtime = daemon.runtime()
    start = daemon.task(runtime.start())
    pid = int((await daemon.started(start))["pid"])
    await daemon.command("ready")
    await start
    return runtime, pid


@pytest.fixture
async def stream_setup(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[asyncio.Future[socket.socket], asyncio.Future[None]]:
    """Gate real stream registration at the asyncio transport boundary."""
    loop = asyncio.get_running_loop()
    connect = loop.create_connection
    entered = loop.create_future()
    release = loop.create_future()

    async def gated(*args: object, **kwargs: object) -> object:
        endpoint = kwargs.get("sock")
        if isinstance(endpoint, socket.socket) and endpoint.family == socket.AF_UNIX:
            entered.set_result(endpoint)
            await release
        return await connect(*args, **kwargs)

    monkeypatch.setattr(loop, "create_connection", gated)
    return entered, release
