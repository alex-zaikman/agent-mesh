"""Send a request and receive a reply through a local agent mesh."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from pydantic import RootModel

from agentmesh.bridge import current_delivery
from agentmesh.bridge.client import connect
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import (
    ServerConfig,
    SpawnContract,
    StartedRuntime,
    open_mesh,
    presets,
)


async def exchange(executable: Path, text: str) -> str:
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
                request = current_delivery()
                assert request is not None
                (action,) = request.actions
                await bridge.send_model(
                    action.target,
                    RootModel(message.root.upper()),
                    kind=action.kind,
                    conversation_id=request.conversation_id,
                    in_reply_to=request.message_id,
                )

            async with InProcessRuntime(RootModel[str], reply) as runtime:
                yield StartedRuntime(runtime)

    async with open_mesh(ServerConfig(executable=executable)) as mesh:
        async with asyncio.timeout(10):
            agent = await mesh.spawn(worker, start_worker)
            source = await mesh.spawn(requester, start_requester)
            await mesh.start_task(
                source,
                worker.name,
                RootModel(text),
                conversation=presets.request_reply(),
            )
            result = await answer
        await agent.stop()
        return result


def main() -> None:
    """Run the example with a caller-provided broker executable."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("nats_server", type=Path, help="path to a local nats-server")
    parser.add_argument("--message", default="hello", help="text to send to the worker")
    args = parser.parse_args()
    print(asyncio.run(exchange(args.nats_server, args.message)))


if __name__ == "__main__":
    main()
