"""Fixtures for the real daemon scenarios."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable

import pytest

from agentmesh.runtimes.daemon import DaemonRuntime
from tests.toolkit.daemons import DaemonProgram, daemon_program


@pytest.fixture
async def daemon() -> AsyncIterator[DaemonProgram]:
    async with daemon_program() as program:
        yield program


@pytest.fixture
async def advance_deadline(monkeypatch: pytest.MonkeyPatch) -> Callable[[float], None]:
    loop = asyncio.get_running_loop()
    clock = loop.time
    shift = [0.0]
    monkeypatch.setattr(loop, "time", lambda: clock() + shift[0])

    def advance(seconds: float) -> None:
        shift[0] += seconds

    return advance


@pytest.fixture
async def ready_daemon(daemon: DaemonProgram) -> tuple[DaemonRuntime, int]:
    runtime = daemon.runtime()
    start = daemon.task(runtime.start())
    pid = int((await daemon.observe("started"))["pid"])
    await daemon.command("ready")
    await start
    return runtime, pid
