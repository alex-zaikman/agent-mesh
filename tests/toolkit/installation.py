"""Local setup peers and CLI probes."""

from __future__ import annotations

import asyncio
import hashlib
import io
import os
import signal
import subprocess
import sys
import tarfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from agentmesh.broker.installer import (
    BINARY_NAME,
    CHECKSUMS,
    VERSION,
    Checksums,
    archive_name,
    this_target,
)
from tests.toolkit.executables import StandIn
from tests.toolkit.processes import HUNG_TEST_GUARD


def packed(
    binary: bytes, *, name: str = BINARY_NAME, kind: bytes = tarfile.REGTYPE
) -> bytes:
    """Return an archive laid out like this platform's release, holding `binary`."""
    folder = archive_name(this_target()).removesuffix(".tar.gz")
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        member = tarfile.TarInfo(f"{folder}/{name}")
        member.type = kind
        member.size = len(binary)
        member.mode = 0o755
        archive.addfile(member, io.BytesIO(binary))
    return buffer.getvalue()


@asynccontextmanager
async def release_peer(body: bytes, status: int = 200) -> AsyncIterator[str]:
    async def respond(request: web.Request) -> web.Response:
        return web.Response(body=body, status=status)

    app = web.Application()
    app.router.add_get(f"/v{VERSION}/{archive_name(this_target())}", respond)
    async with TestServer(app) as server:
        yield str(server.make_url("/")).rstrip("/")


def pin(monkeypatch: pytest.MonkeyPatch, archive: bytes, binary: bytes) -> Checksums:
    checks = Checksums(
        hashlib.sha256(archive).hexdigest(), hashlib.sha256(binary).hexdigest()
    )
    monkeypatch.setitem(CHECKSUMS, this_target(), checks)
    return checks


def command(home: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(Path(sys.executable).with_name("agent-mesh")), *args],
        env={**os.environ, "HOME": str(home)},
        capture_output=True,
        check=False,
        text=True,
        timeout=HUNG_TEST_GUARD,
    )


async def interrupt_demo(server: StandIn) -> tuple[int, int]:
    process = await asyncio.create_subprocess_exec(
        Path(sys.executable).with_name("agent-mesh"),
        "demo",
        "--nats-server",
        server.executable,
    )
    try:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            pid = await server.started()
            process.send_signal(signal.SIGINT)
            return await process.wait(), pid
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


def kill_writer(path: Path, stage: str, binary: bytes) -> None:
    # Intercept the OS boundary only in a disposable interpreter.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os, signal, sys, hashlib
from pathlib import Path
from agentmesh.broker.installer import Checksums, unpack
from tests.toolkit.installation import packed
path, stage = sys.argv[1:]
binary = sys.stdin.buffer.read()
archive = packed(binary)
checks = Checksums(hashlib.sha256(archive).hexdigest(), hashlib.sha256(binary).hexdigest())
replace = os.replace
def interrupt(src, dst):
    if stage == 'after':
        replace(src,dst)
    os.kill(os.getpid(),signal.SIGKILL)
os.replace = interrupt
unpack(archive,checks,Path(path))
""",
            str(path),
            stage,
        ],
        input=binary,
        check=False,
        timeout=HUNG_TEST_GUARD,
    )
    assert result.returncode == -signal.SIGKILL
