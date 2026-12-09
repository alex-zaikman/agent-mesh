"""Stand-ins for `nats-server`, for the failures a real server will not show.

`idle_executable` starts and never becomes ready. `stubborn_executable`
becomes ready, with a ports file and a greeting, and ignores the stop signal.
Each records its process id when it starts, and the stubborn one records each
stop signal it ignores. Each fixture kills its process on teardown, so a
failing test leaves nothing running.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from string import Template

import pytest

from agentmesh.broker.server import (
    GREETING_PREFIX,
    HOST,
    PORTS_FILE_DIR_FLAG,
    PORTS_FILE_SUFFIX,
    PORTS_KEY,
)

PID_RECORD = "pid"
SIGNAL_RECORD = "signalled"
RECORD_POLL_SECONDS = 0.01

# A record is written beside its name, then renamed, so it is never partial.
SCRIPT = Template("""\
#!$python -I
import json, os, signal, socket, sys
from pathlib import Path


def record(name, text):
    partial = Path($records) / (name + ".partial")
    partial.write_text(text)
    partial.replace(partial.with_suffix(""))


$prepare
record($pid_record, str(os.getpid()))
$serve
""")

IDLE_SERVE = "signal.pause()"

STUBBORN_PREPARE = f"""\
signal.signal(signal.SIGTERM, lambda *_: record({SIGNAL_RECORD!r}, "SIGTERM"))
"""

STUBBORN_SERVE = f"""\
ports_dir = Path(sys.argv[sys.argv.index({PORTS_FILE_DIR_FLAG!r}) + 1])
listener = socket.create_server(({HOST!r}, 0))
url = "nats://{HOST}:%d" % listener.getsockname()[1]
ports_file = ports_dir / ("stubborn-server_%d{PORTS_FILE_SUFFIX}" % os.getpid())
ports_file.write_text(json.dumps({{{PORTS_KEY!r}: [url]}}))
while True:
    connection, _ = listener.accept()
    with connection:
        connection.sendall({GREETING_PREFIX!r} + b'{{"version": "stubborn"}}\\r\\n')
"""


@dataclass(frozen=True)
class StandIn:
    """A stand-in's executable, and what its process has recorded."""

    executable: Path
    records: Path

    async def started(self) -> int:
        """Wait until the process has started, and return its id."""
        return int(await self._recorded(PID_RECORD))

    async def signalled(self) -> None:
        """Wait until the process has received a stop signal."""
        await self._recorded(SIGNAL_RECORD)

    def kill(self) -> None:
        """Kill the process, if it started and still runs."""
        pid_record = self.records / PID_RECORD
        if not pid_record.exists():
            return
        with contextlib.suppress(ProcessLookupError):
            os.kill(int(pid_record.read_text()), signal.SIGKILL)

    async def _recorded(self, name: str) -> str:
        record = self.records / name
        while not record.exists():
            await asyncio.sleep(RECORD_POLL_SECONDS)
        return record.read_text()


@pytest.fixture
def idle_executable(tmp_path: Path) -> Iterator[StandIn]:
    """Return a stand-in that starts and never becomes ready."""
    with _installed(tmp_path / "idle-server", prepare="", serve=IDLE_SERVE) as idle:
        yield idle


@pytest.fixture
def stubborn_executable(tmp_path: Path) -> Iterator[StandIn]:
    """Return a stand-in that becomes ready and ignores the stop signal."""
    with _installed(
        tmp_path / "stubborn-server", prepare=STUBBORN_PREPARE, serve=STUBBORN_SERVE
    ) as stubborn:
        yield stubborn


@contextlib.contextmanager
def _installed(executable: Path, prepare: str, serve: str) -> Iterator[StandIn]:
    records = executable.with_name(f"{executable.name}-records")
    records.mkdir()
    executable.write_text(
        SCRIPT.substitute(
            python=sys.executable,
            records=repr(str(records)),
            pid_record=repr(PID_RECORD),
            prepare=prepare,
            serve=serve,
        )
    )
    executable.chmod(0o755)
    stand_in = StandIn(executable, records)
    try:
        yield stand_in
    finally:
        stand_in.kill()
