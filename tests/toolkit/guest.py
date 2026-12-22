"""Run the packaged relay entry point with real process pipes."""

from __future__ import annotations

import asyncio
import socket
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from uuid import uuid4

from agentmesh.contract.relay import Setup, Start, record
from agentmesh.contract.trace import DeliveryContext
from agentmesh.sidecar.tasks import open_tasks
from agentmesh.spawner.paths import socket_path
from tests.toolkit.conversations import WORKER, incoming, opening, reserve
from tests.toolkit.processes import HUNG_TEST_GUARD


@asynccontextmanager
async def one_way_socket(challenge: bytes) -> AsyncGenerator[tuple[socket.socket, str]]:
    """Queue a readable probe whose peer has already closed its return path."""
    with socket_path() as path, socket.socket(socket.AF_UNIX) as listener:
        listener.setblocking(False)
        listener.bind(str(path))
        listener.listen(2)
        with socket.socket(socket.AF_UNIX) as client:
            client.setblocking(False)
            loop = asyncio.get_running_loop()
            await loop.sock_connect(client, str(path))
            await loop.sock_sendall(client, challenge)
        async with asyncio.timeout(HUNG_TEST_GUARD):
            yield listener, str(path)


@asynccontextmanager
async def guest(*argv: str) -> AsyncGenerator[asyncio.subprocess.Process]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "agentmesh.bridge.relay",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            setup = Setup(challenge=uuid4(), argv=argv)
            reader, writer = pipes(process)
            writer.write(record(setup))
            if await reader.readline() != setup.probe:
                raise ValueError("relay probe mismatch")
            yield process
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


async def admitted_work(payload: str, placeholder: str = "") -> Start:
    async with open_tasks() as tasks:
        message = await reserve(tasks, opening())
        received = await tasks.admit(incoming(message), WORKER, lambda: True, wake=True)
        return Start(
            challenge=uuid4(),
            delivery=DeliveryContext.model_validate(received, from_attributes=True),
            trace_id=message.trace_id,
            payload=payload,
            placeholder=placeholder,
        )


def pipes(
    process: asyncio.subprocess.Process,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    if process.stdin is None or process.stdout is None:
        raise RuntimeError("relay requires both pipes")
    return process.stdout, process.stdin


async def start(
    process: asyncio.subprocess.Process, payload: str, placeholder: str = ""
) -> Start:
    work = await admitted_work(payload, placeholder)
    reader, writer = pipes(process)
    writer.write(record(work))
    await writer.drain()
    if await reader.readexactly(len(work.admitted)) != work.admitted:
        raise ValueError("relay admission mismatch")
    return work
