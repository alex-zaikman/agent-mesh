"""Drive the sample daemon and collect observations independently of stdio."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from collections.abc import AsyncIterator, Coroutine
from contextlib import asynccontextmanager
from pathlib import Path

from agentmesh.broker.server import HOST
from agentmesh.runtimes.daemon import DaemonRuntime
from tests.toolkit.ports import ANY_FREE_PORT
from tests.toolkit.processes import kill

STARTUP_TIMEOUT = 8.0
WAKE_TIMEOUT = 8.0


class DaemonProgram:
    """Own the sample daemon's test connection and track its children."""

    def __init__(self) -> None:
        self.port = 0
        self._writer: asyncio.Future[asyncio.StreamWriter] = (
            asyncio.get_running_loop().create_future()
        )
        self._peer_closed = asyncio.Event()
        self._observations: asyncio.Queue[dict[str, object]] = asyncio.Queue()
        self.turns: list[dict[str, object]] = []
        self._descendant: int | None = None
        self._runtimes: list[DaemonRuntime] = []
        self._tasks: list[asyncio.Task[object]] = []

    def runtime(
        self, *, stop_timeout: float = 0, executable: str = sys.executable
    ) -> DaemonRuntime:
        """Configure a runtime with the real daemon and an empty environment."""
        runtime = DaemonRuntime(
            [
                executable,
                "-I",
                str(Path(__file__).with_name("daemonpeer.py")),
                HOST,
                str(self.port),
            ],
            {},
            stop_timeout,
            startup_timeout=STARTUP_TIMEOUT,
            wake_timeout=WAKE_TIMEOUT,
        )
        self._runtimes.append(runtime)
        return runtime

    def task[T](self, work: Coroutine[object, object, T]) -> asyncio.Task[T]:
        """Schedule a scenario task and retain it for teardown on test failure."""
        task = asyncio.create_task(work)
        self._tasks.append(task)
        return task

    async def command(self, kind: str, *args: object) -> None:
        """Release one gate or tell the sample daemon which fault to inject."""
        writer = await asyncio.shield(self._writer)
        writer.write(json.dumps([kind, *args]).encode() + b"\n")
        await writer.drain()

    async def observe(self, kind: str) -> dict[str, object]:
        """Get the next report and check its ordering."""
        report = await self._observations.get()
        assert report.pop("kind") == kind
        return report

    async def wait_peer_closed(self) -> None:
        """Wait for EOF on the test connection."""
        await self._peer_closed.wait()

    async def receive(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self._writer.set_result(writer)
        try:
            async for data in reader:
                report = json.loads(data)
                match report["kind"]:
                    case "descendant":
                        self._descendant = report["pid"]
                    case "turn":
                        self.turns.append(report.copy())
                self._observations.put_nowait(report)
        except ConnectionResetError:
            pass
        finally:
            writer.close()
            self._peer_closed.set()

    async def close(self) -> None:
        """Reap direct children and release the intentionally orphaned peer."""
        if not self._peer_closed.is_set() and self._descendant is not None:
            kill(self._descendant)
        try:
            for runtime in self._runtimes:
                await runtime.stop()
        finally:
            for task in self._tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*self._tasks, return_exceptions=True)


@asynccontextmanager
async def daemon_program() -> AsyncIterator[DaemonProgram]:
    """Provide a private observation server for one sample daemon."""
    program = DaemonProgram()
    server = await asyncio.start_server(
        program.receive, HOST, ANY_FREE_PORT, limit=2**21
    )
    assert server.sockets
    program.port = server.sockets[0].getsockname()[1]
    try:
        yield program
    finally:
        try:
            await program.close()
        finally:
            server.close()
            server.close_clients()
            with contextlib.suppress(ConnectionResetError):
                await server.wait_closed()
