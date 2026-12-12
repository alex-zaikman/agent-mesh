"""A real local child that reports how it was started and what it read."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from string import Template

from agentmesh.broker.server import HOST
from tests.toolkit.ports import ANY_FREE_PORT
from tests.toolkit.processes import kill

_SCRIPT = Template("""\
#!$python -I
import json, os, signal, socket, sys
from pathlib import Path

mode = Path(sys.argv[1]).read_text().strip()
record = Path(sys.argv[2])

def report(event):
    with socket.create_connection(($host, $port)) as connection:
        connection.sendall(("%s %s\\n" % (event, os.getpid())).encode())

report("started")

if mode == "echo":
    text = sys.stdin.read()
    payload = {
        "argv": sys.argv,
        "env": dict(os.environ),
        "pgid": os.getpgid(0),
        "pid": os.getpid(),
        "stdin": text,
    }
    with record.open("a") as handle:
        handle.write(json.dumps(payload) + "\\n")
    report("recorded")
elif mode.startswith("status "):
    sys.stdin.read()
    raise SystemExit(int(mode.removeprefix("status ")))
elif mode == "hold":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.pause()
elif mode == "wait":
    signal.pause()
elif mode == "close":
    os.close(0)
    raise SystemExit(0)
elif mode == "flood":
    chunk = b"x" * 65536
    while True:
        sys.stdout.buffer.write(chunk)
        sys.stdout.buffer.flush()
else:
    raise SystemExit(2)
""")


@dataclass(frozen=True)
class Invocation:
    """What one child observed about its start and its stdin."""

    argv: tuple[str, ...]
    env: dict[str, str]
    pgid: int
    pid: int
    stdin: str


class Program:
    """One installed child program and the reports its processes send."""

    def __init__(self, directory: Path) -> None:
        self.executable = directory / "agent"
        self.mode = directory / "mode"
        self.record = directory / "record"
        self._pids: list[int] = []
        self._started: asyncio.Queue[int] = asyncio.Queue()
        self._recorded: asyncio.Queue[int] = asyncio.Queue()

    def argv(self) -> list[str]:
        """Return the absolute command for one run of this program."""
        return [str(self.executable), str(self.mode), str(self.record)]

    def set_mode(self, mode: str) -> None:
        """Choose what the next child does."""
        self.mode.write_text(mode)

    def invocations(self) -> tuple[Invocation, ...]:
        """Return the echo records written so far, in order."""
        if not self.record.exists():
            return ()
        found: list[Invocation] = []
        for line in self.record.read_text().splitlines():
            if not line:
                continue
            payload = json.loads(line)
            found.append(
                Invocation(
                    argv=tuple(payload["argv"]),
                    env=dict(payload["env"]),
                    pgid=payload["pgid"],
                    pid=payload["pid"],
                    stdin=payload["stdin"],
                )
            )
        return tuple(found)

    async def started(self) -> int:
        """Wait until the next child has started, and return its id."""
        return await self._started.get()

    async def recorded(self) -> int:
        """Wait until a child has written its stdin record."""
        return await self._recorded.get()

    def kill(self) -> None:
        """Kill every child that started, if it still runs."""
        for pid in self._pids:
            kill(pid)

    async def receive(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Take one child's start report."""
        with contextlib.closing(writer):
            async for line in reader:
                event, _, detail = line.decode().strip().partition(" ")
                pid = int(detail)
                match event:
                    case "started":
                        self._pids.append(pid)
                        self._started.put_nowait(pid)
                    case "recorded":
                        self._recorded.put_nowait(pid)


@asynccontextmanager
async def agent_program(directory: Path) -> AsyncIterator[Program]:
    """Install a child program under `directory` and kill any child still running."""
    directory.mkdir(parents=True, exist_ok=True)
    program = Program(directory)
    server = await asyncio.start_server(program.receive, HOST, ANY_FREE_PORT)
    try:
        listening = server.sockets
        assert listening is not None and listening[0] is not None
        program.executable.write_text(
            _SCRIPT.substitute(
                python=sys.executable,
                host=repr(HOST),
                port=listening[0].getsockname()[1],
            )
        )
        program.executable.chmod(0o755)
        program.set_mode("echo")
        yield program
    finally:
        program.kill()
        server.close()
        server.close_clients()
        await server.wait_closed()
