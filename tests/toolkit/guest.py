"""Run the packaged relay entry point with real process pipes."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from uuid import uuid4

from agentmesh.contract.relay import Setup, Start, record
from agentmesh.contract.trace import DeliveryContext
from agentmesh.sidecar.tasks import open_tasks
from tests.toolkit.conversations import WORKER, incoming, opening, reserve
from tests.toolkit.processes import HUNG_TEST_GUARD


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
            process.stdin.write(record(setup))
            assert await process.stdout.readline() == setup.probe
            yield process
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


async def start(process: asyncio.subprocess.Process, payload: str) -> Start:
    async with open_tasks() as tasks:
        message = await reserve(tasks, opening())
        received = await tasks.admit(incoming(message), WORKER, lambda: True, wake=True)
        work = Start(
            challenge=uuid4(),
            delivery=DeliveryContext.model_validate(received, from_attributes=True),
            correlation_id=message.correlation_id,
            payload=payload,
        )
    process.stdin.write(record(work))
    await process.stdin.drain()
    assert await process.stdout.readexactly(len(work.admitted)) == work.admitted
    return work
