"""Isolated test credentials, subprocesses and broker evidence for admission."""

from __future__ import annotations

import asyncio
import json
import re
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from tachles.broker.directory import RELOAD_CONFIRMED
from tachles.broker.server import HOST, RunningServer
from tachles.contract.subjects import relay_subject
from tests.toolkit.hub import HOSTS, reloadable

# Precomputed low-cost bcrypt for these public, loopback-only test strings.
_FIRST = "$2y$04$zV5sdI5upFhqyxfbaqW8B.EBx9.o/foGK/2nV4atIyNjTrnR1wGO."
_SECOND = "$2y$04$7oKkGyKrlUc/f4f3cWbQcuJL/PK1eoxIk6fpNGZbGfNCigI33oIsC"
_ROTATED = "$2y$04$B7YO7/xT/Sk8efRxsuIWae2KSR/mNbchdXlFB8Dsb5HMcopgxoofi"


def credentials(root: Path, *, rotate: bool = False) -> None:
    a, b = HOSTS
    (root / f"{a}.bcrypt").write_text(_ROTATED if rotate else _FIRST)
    (root / f"{b}.bcrypt").write_text(_SECOND)
    (root / a).write_text(
        "synthetic-rotated-test-only" if rotate else "synthetic-alpha-test-only"
    )
    (root / b).write_text("synthetic-beta-test-only")


@asynccontextmanager
async def admitted(root: Path) -> AsyncIterator[RunningServer]:
    credentials(root)
    async with reloadable(root) as server:
        for host, peer in (HOSTS, HOSTS[::-1]):
            config = {
                "host": host,
                "peer": peer,
                "hub": f"{HOST}:{server.port}",
                "ca": str(root / "hub.pem"),
                "password_file": str(root / host),
                "mode": "direct",
            }
            (root / f"{host}.toml").write_text(
                "".join(f"{k} = {json.dumps(v)}\n" for k, v in config.items())
            )
        yield server


@dataclass
class Role:
    process: asyncio.subprocess.Process

    async def expect(self, message: str) -> None:
        assert self.process.stdout
        line = await self.process.stdout.readline()
        assert line.decode().strip() == message

    async def answer(self, value: str = "") -> None:
        assert self.process.stdin
        self.process.stdin.write(value.encode() + b"\n")
        await self.process.stdin.drain()

    async def finished(self) -> None:
        assert await self.process.wait() == 0
        assert self.process.stdout and not await self.process.stdout.read()


@asynccontextmanager
async def role(root: Path, action: str) -> AsyncIterator[Role]:
    host = HOSTS[0] if action == "initiate" else HOSTS[1]
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "tests.toolkit.admission",
        action,
        root / f"{host}.toml",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        assert process.stdout
        assert (await process.stdout.readline()).startswith(
            f"host={host} client=".encode()
        )
        yield Role(process)
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


def _denials(host: str, peer: str) -> tuple[str, str]:
    return (
        f'Publish Violation - Subject "{relay_subject(peer, host)}"',
        f'Subscription Violation - Subject "{relay_subject(host, peer)}"',
    )


async def wait_for_violations(
    server: RunningServer, start: int, host: str, peer: str
) -> int:
    # Client checkpoints and server diagnostics arrive on independent pipes.
    for denial in _denials(host, peer):
        assert await server.log.until(start, (denial,), server.ready_timeout)
    return violations(server, start, host, peer)


def violations(server: RunningServer, start: int, host: str, peer: str) -> int:
    """Require both denials on the same authenticated connection."""
    lines = server.log.since(start)
    ids = set()
    for denial in _denials(host, peer):
        entries = [
            line for line in lines if f'/user:{host}"' in line and denial in line
        ]
        assert len(entries) == 1
        match = re.search(r"cid:(\d+) ", entries[0])
        assert match
        ids.add(int(match[1]))
    assert len(ids) == 1
    return ids.pop()


def refused_logins(server: RunningServer, start: int) -> set[str]:
    """Only a new dial lacks an authenticated client label on its error."""
    return {
        match[1]
        for line in server.log.since(start)
        if (
            match := re.search(r'cid:\d+ - authentication error - User "([^"]+)"', line)
        )
    }


async def assert_refused_logins(server: RunningServer, start: int, *users: str) -> None:
    expected = set(users)
    while (seen := refused_logins(server, start)) < expected:
        assert await server.log.until(
            server.log.mark(), ("authentication error",), server.ready_timeout
        )
    assert seen == expected


def retired(server: RunningServer, start: int, cid: int, *, removed: bool) -> bool:
    """Deleting a user closes it before NATS reauthenticates the surviving users."""
    lines = server.log.since(start)
    event = (
        "Client connection closed: Client Closed" if removed else "authentication error"
    )
    changed = False
    closed = False
    for line in lines:
        if "Reloaded: authorization users" in line:
            changed = True
        if RELOAD_CONFIRMED in line:
            return closed
        if changed and f"cid:{cid} " in line and event in line:
            closed = True
    return False
