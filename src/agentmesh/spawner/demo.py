"""Send a request and receive a reply through a local agent mesh."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path

from agentmesh.bridge import Kind, SendReceipt
from agentmesh.bridge.client import BridgeClient
from agentmesh.broker.server import ServerConfig
from agentmesh.contract import presets
from agentmesh.contract.protocol import Refused
from agentmesh.contract.spawn import SpawnContract
from agentmesh.spawner.local import on_text
from agentmesh.spawner.mesh import open_mesh


async def exchange(
    executable: Path,
    text: str,
    *,
    on_receipt: Callable[[SendReceipt], None] | None = None,
) -> str:
    """Start two agents and return the worker's reply."""
    answer: asyncio.Future[str] = asyncio.get_running_loop().create_future()
    requester = SpawnContract("requester", can_talk_to=("worker",))
    worker = SpawnContract("worker", can_talk_to=(requester.name,))

    async def accept_reply(reply: str) -> None:
        answer.set_result(reply)

    async def shout(request: str, bridge: BridgeClient) -> None:
        await bridge.reply(Kind.RESULT, request.upper())

    async with open_mesh(ServerConfig(executable=executable)) as mesh:
        async with asyncio.timeout(10):
            agent = await mesh.spawn(worker, on_text(shout))
            source = await mesh.spawn(requester, on_text(accept_reply))
            sent = await mesh.start_task(
                source, worker.name, text, conversation=presets.request_reply()
            )
            if isinstance(sent, Refused):
                raise RuntimeError(f"Task refused ({sent.code})")  # noqa: TRY004 - domain refusal
            if on_receipt:
                on_receipt(sent)
            result = await answer
        await agent.stop()
        return result
