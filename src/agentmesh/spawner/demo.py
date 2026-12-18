"""Send a request and receive a reply through a local agent mesh."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from pathlib import Path

from pydantic import RootModel

from agentmesh.bridge import Kind, SendReceipt
from agentmesh.bridge.client import connect
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import (
    Refused,
    ServerConfig,
    SpawnContract,
    StartedRuntime,
    open_mesh,
    presets,
)


async def exchange(
    executable: Path,
    text: str,
    *,
    on_receipt: Callable[[SendReceipt], None] | None = None,
) -> str:
    """Start two agents and return the worker's reply."""
    loop = asyncio.get_running_loop()
    answer: asyncio.Future[str] = loop.create_future()
    requester = SpawnContract("requester", can_talk_to=("worker",))
    worker = SpawnContract("worker", can_talk_to=(requester.name,))

    async def accept_reply(message: RootModel[str]) -> None:
        answer.set_result(message.root)

    @asynccontextmanager
    async def start_requester(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with InProcessRuntime(RootModel[str], accept_reply) as runtime:
            yield StartedRuntime(runtime)

    @asynccontextmanager
    async def start_worker(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with connect(path) as bridge:

            async def reply(message: RootModel[str]) -> None:
                await bridge.reply(Kind.RESULT, RootModel(message.root.upper()))

            async with InProcessRuntime(RootModel[str], reply) as runtime:
                yield StartedRuntime(runtime)

    async with open_mesh(ServerConfig(executable=executable)) as mesh:
        async with asyncio.timeout(10):
            agent = await mesh.spawn(worker, start_worker)
            source = await mesh.spawn(requester, start_requester)
            sent = await mesh.start_task(
                source,
                worker.name,
                RootModel(text),
                conversation=presets.request_reply(),
            )
            if isinstance(sent, Refused):
                raise RuntimeError(f"Task refused ({sent.code})")  # noqa: TRY004 - domain refusal
            if on_receipt:
                on_receipt(sent)
            result = await answer
        await agent.stop()
        return result
