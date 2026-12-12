"""Send a request and receive a reply through a local agent mesh."""

import argparse
import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from pydantic import RootModel

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import ServerConfig, SpawnContract, StartedRuntime, open_mesh


async def exchange(executable: Path, text: str) -> str:
    """Start two agents and return the worker's reply."""
    loop = asyncio.get_running_loop()
    sender: asyncio.Future[BridgeClient] = loop.create_future()
    answer: asyncio.Future[str] = loop.create_future()
    requester = SpawnContract("requester", can_talk_to=("worker",))
    worker = SpawnContract("worker", can_talk_to=(requester.name,))

    async def accept_reply(message: RootModel[str]) -> None:
        answer.set_result(message.root)

    @asynccontextmanager
    async def start_requester(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with (
            connect(path) as bridge,
            InProcessRuntime(RootModel[str], accept_reply) as runtime,
        ):
            sender.set_result(bridge)
            yield StartedRuntime(runtime)

    @asynccontextmanager
    async def start_worker(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with connect(path) as bridge:

            async def reply(message: RootModel[str]) -> None:
                await bridge.send_model(requester.name, RootModel(message.root.upper()))

            async with InProcessRuntime(RootModel[str], reply) as runtime:
                yield StartedRuntime(runtime)

    async with open_mesh(ServerConfig(executable=executable)) as mesh:
        async with asyncio.timeout(10):
            agent = await mesh.spawn(worker, start_worker)
            await mesh.spawn(requester, start_requester)
            bridge = await sender
            await bridge.send_model(worker.name, RootModel(text))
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
