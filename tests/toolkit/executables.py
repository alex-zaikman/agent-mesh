"""Stand-ins for `nats-server`, for the failures a real server will not show.

`idle_executable` starts and never becomes ready. `silent_executable` logs a
listening port and never accepts a connection. `stubborn_executable` becomes
ready, with the listening line and a greeting, and ignores the stop signal. Each reports to its fixture over a loopback connection: its process
id when it starts, and for the stubborn one each stop signal it ignores. A
test awaits a report instead of polling for it. Each fixture kills its
process on teardown, so a failing test leaves nothing running.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import sys
from collections.abc import AsyncGenerator, AsyncIterator
from pathlib import Path
from string import Template

import pytest

from agentmesh.broker.server import GREETING_PREFIX, HOST, LISTENING_ON
from tests.toolkit.binary import NATS_SERVER
from tests.toolkit.ports import ANY_FREE_PORT

STARTED = "started"
SIGNALLED = "signalled"

SCRIPT = Template("""\
#!$python -I
import signal, socket, os

reports = socket.create_connection(($host, $report_port))


def report(event, detail=""):
    reports.sendall(("%s %s\\n" % (event, detail)).encode())


$prepare
report($started, os.getpid())
$serve
""")

IDLE_SERVE = "signal.pause()"

SILENT_SERVE = f"""\
listener = socket.create_server(({HOST!r}, {ANY_FREE_PORT}))
print("{LISTENING_ON}{HOST}:%d" % listener.getsockname()[1], flush=True)
listener.close()
signal.pause()
"""

STUBBORN_PREPARE = f"""\
signal.signal(signal.SIGTERM, lambda *_: report({SIGNALLED!r}))
"""

STUBBORN_SERVE = f"""\
listener = socket.create_server(({HOST!r}, {ANY_FREE_PORT}))
print("{LISTENING_ON}{HOST}:%d" % listener.getsockname()[1], flush=True)
while True:
    connection, _ = listener.accept()
    with connection:
        connection.sendall(
            {GREETING_PREFIX!r}
            + b'{{"version": "stubborn", "host": "{HOST}"}}\\r\\n'
        )
"""


class StandIn:
    """A stand-in's executable, and the reports its process sends."""

    def __init__(self, executable: Path) -> None:
        self.executable = executable
        self._reports: dict[str, asyncio.Queue[str]] = {
            STARTED: asyncio.Queue(),
            SIGNALLED: asyncio.Queue(),
        }
        self._pids: list[int] = []

    async def started(self) -> int:
        """Wait until the process has started, and return its id."""
        return int(await self._reports[STARTED].get())

    async def signalled(self) -> None:
        """Wait until the process has received a stop signal."""
        await self._reports[SIGNALLED].get()

    def kill(self) -> None:
        """Kill every process that started, if it still runs."""
        for pid in self._pids:
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)

    async def receive(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Take a process's reports until its connection ends."""
        with contextlib.closing(writer):
            async for line in reader:
                event, _, detail = line.decode().strip().partition(" ")
                if event == STARTED:
                    self._pids.append(int(detail))
                self._reports[event].put_nowait(detail)


@pytest.fixture
async def idle_executable(tmp_path: Path) -> AsyncIterator[StandIn]:
    """Return a stand-in that starts and never becomes ready."""
    async with _installed(tmp_path / "idle-server", "", IDLE_SERVE) as idle:
        yield idle


@pytest.fixture
async def silent_executable(tmp_path: Path) -> AsyncIterator[StandIn]:
    """Return a stand-in that logs a listening port and never accepts."""
    async with _installed(tmp_path / "silent-server", "", SILENT_SERVE) as silent:
        yield silent


@pytest.fixture
async def stubborn_executable(tmp_path: Path) -> AsyncIterator[StandIn]:
    """Return a stand-in that becomes ready and ignores the stop signal."""
    async with _installed(
        tmp_path / "stubborn-server", STUBBORN_PREPARE, STUBBORN_SERVE
    ) as stubborn:
        yield stubborn


@contextlib.asynccontextmanager
async def _installed(
    executable: Path, prepare: str, serve: str
) -> AsyncGenerator[StandIn]:
    stand_in = StandIn(executable)
    reports = await asyncio.start_server(stand_in.receive, HOST, ANY_FREE_PORT)
    try:
        executable.write_text(
            SCRIPT.substitute(
                python=sys.executable,
                host=repr(HOST),
                report_port=reports.sockets[0].getsockname()[1],
                started=repr(STARTED),
                prepare=prepare,
                serve=serve,
            )
        )
        executable.chmod(0o755)
        yield stand_in
    finally:
        stand_in.kill()
        reports.close()
        reports.close_clients()
        await reports.wait_closed()


@pytest.fixture
async def reporting_broker(tmp_path: Path) -> AsyncIterator[StandIn]:
    """Report the PID before exec into the pinned real broker."""
    exec_broker = f"import sys; os.execv({str(NATS_SERVER.resolve())!r}, [{str(NATS_SERVER)!r}, *sys.argv[1:]])"
    async with _installed(tmp_path / "reporting-server", "", exec_broker) as reporter:
        yield reporter
