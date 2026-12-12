"""Drive the sample daemon and collect observations independently of stdio."""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
import sys
from collections.abc import AsyncIterator, Coroutine
from contextlib import asynccontextmanager, nullcontext
from pathlib import Path

import pytest

from agentmesh.broker.server import HOST
from agentmesh.runtimes.daemon import DaemonRuntime
from tests.toolkit.ports import ANY_FREE_PORT
from tests.toolkit.processes import HUNG_TEST_GUARD, kill, wait_through_guard
from tests.toolkit.tasks import CompletionGate

STARTUP_TIMEOUT = 8.0
WAKE_TIMEOUT = 8.0


class ObservedDaemon(DaemonRuntime):
    """Expose the sidecar's real wake receipt and optional test gates."""

    receipts: asyncio.Queue[asyncio.Event]
    before_wake: asyncio.Event | None
    completion: CompletionGate | None = None

    async def wake(self, payload: str, *, receipt: asyncio.Event | None = None) -> None:
        assert receipt is not None
        self.receipts.put_nowait(receipt)
        if self.before_wake is not None:
            await self.before_wake.wait()
        with self.completion.hold_next_task() if self.completion else nullcontext():
            await super().wake(payload, receipt=receipt)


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
        self._pids: set[int] = set()
        self._runtimes: list[DaemonRuntime] = []
        self._tasks: list[asyncio.Task[object]] = []

    def runtime(
        self, *, stop_timeout: float = 0, executable: str = sys.executable
    ) -> DaemonRuntime:
        """Configure a runtime with the real daemon and an empty environment."""
        return self._runtime(DaemonRuntime, stop_timeout, executable)

    def observed_runtime(
        self,
        *,
        stop_timeout: float = 0,
        before_wake: asyncio.Event | None = None,
    ) -> ObservedDaemon:
        """Observe receipt without replacing the daemon's control protocol."""
        runtime = self._runtime(ObservedDaemon, stop_timeout, sys.executable)
        runtime.receipts = asyncio.Queue()
        runtime.before_wake = before_wake
        return runtime

    def _runtime[R: DaemonRuntime](
        self, kind: type[R], stop_timeout: float, executable: str
    ) -> R:
        runtime = kind(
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

    async def started(self, start: asyncio.Task[None]) -> dict[str, object]:
        """Get the startup report or surface a failure before the peer connects."""
        observation = self.task(self.observe("started"))
        await asyncio.wait((start, observation), return_when=asyncio.FIRST_COMPLETED)
        if start.done():
            start.result()
            raise AssertionError("runtime start completed before the ready gate")
        return await observation

    async def command(self, kind: str, *args: object) -> None:
        """Release one gate or tell the sample daemon which fault to inject."""
        writer = await asyncio.shield(self._writer)
        writer.write(json.dumps([kind, *args]).encode() + b"\n")
        await writer.drain()

    async def queue_reply_before_poll(self, reply: bytes) -> None:
        """Hold this event-loop turn until the peer has sent the control bytes."""
        with socket.create_server((HOST, ANY_FREE_PORT)) as listener:
            listener.settimeout(HUNG_TEST_GUARD)
            port = listener.getsockname()[1]
            await self.command("reply and signal", reply.hex(), port)
            confirmation, _ = listener.accept()
            confirmation.close()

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
                    case "started":
                        self._pids.add(report["pid"])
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
            stopping = asyncio.gather(*(runtime.stop() for runtime in self._runtimes))
            if not await self._settle(stopping):
                raise AssertionError("daemon teardown exceeded the hung-test guard")
            stopping.result()
        finally:
            for task in self._tasks:
                if not task.done():
                    task.cancel()
            tasks = asyncio.gather(*self._tasks, return_exceptions=True)
            if not await self._settle(tasks):
                raise AssertionError("scenario tasks survived daemon teardown")

    async def _settle(self, work: asyncio.Future[object]) -> bool:
        if await wait_through_guard(work):
            return True
        for pid in self._pids:
            kill(pid)
        await wait_through_guard(work)
        return False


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


@pytest.fixture
async def daemon() -> AsyncIterator[DaemonProgram]:
    async with daemon_program() as program:
        yield program
