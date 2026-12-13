"""Run two mock agents on a real local mesh.

The agents use scripted messages without calling an LLM. The mesh allows
one clarification and blocks the courtesy reply after the result.
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from pydantic import BaseModel

from agentmesh.bridge import Refused, SendReceipt, current_delivery
from agentmesh.bridge.client import connect
from agentmesh.runtimes.handler import in_process
from agentmesh.spawner import (
    ServerConfig,
    SpawnContract,
    StartedRuntime,
    open_mesh,
    presets,
)


class Message(BaseModel):
    text: str


def scripted_reply(kind: str, message: Message) -> tuple[str, Message]:
    """Choose the mock agent's next message independently of the mesh rules."""
    match kind:
        case "request":
            return "question", Message(text="Who is it for?")
        case "question":
            return "answer", Message(text="Ada")
        case "answer":
            return "result", Message(text=f"Hello, {message.text}!")
        case "result":
            # Deliberately try to reply after the conversation has closed.
            return "thanks", Message(text="Thanks!")
        case _:
            raise ValueError(f"Unexpected message kind {kind}")


async def collaborate(executable: Path) -> None:
    requester_contract = SpawnContract("requester", can_talk_to=("worker",))
    worker_contract = SpawnContract("worker", can_talk_to=(requester_contract.name,))
    loop = asyncio.get_running_loop()
    finished: asyncio.Future[tuple[str, SendReceipt | Refused]] = loop.create_future()

    @asynccontextmanager
    async def start_mock_agent(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with connect(path) as bridge:

            @in_process(Message)
            async def handle(message: Message) -> None:
                delivery = current_delivery()
                assert delivery is not None
                replies = ", ".join(action.kind for action in delivery.actions)
                print(
                    f"{delivery.sender} [{delivery.kind}] {message.text}  |  replies = {replies or 'none'}"
                )

                kind, reply = scripted_reply(delivery.kind, message)
                outcome = await bridge.reply(kind, reply)
                if kind == "thanks" or isinstance(outcome, Refused):
                    finished.set_result((kind, outcome))

            async with handle:
                yield StartedRuntime(handle)

    async with open_mesh(ServerConfig(executable=executable)) as mesh:
        async with asyncio.timeout(10):
            worker = await mesh.spawn(worker_contract, start_mock_agent)
            requester = await mesh.spawn(requester_contract, start_mock_agent)
            mock_request = Message(text="Write a greeting.")
            opened = await mesh.start_task(
                requester,
                worker.name,
                mock_request,
                conversation=presets.collaboration(max_questions=1),
            )
            if isinstance(opened, Refused):
                finished.set_result(("request", opened))

            match await finished:
                case "thanks", Refused(code=reason):
                    print(f"{requester.name} [thanks] blocked ({reason})")
                case kind, Refused(code=reason):
                    raise RuntimeError(f"{kind} blocked ({reason})")
                case _:
                    raise RuntimeError("The courtesy reply was unexpectedly accepted")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("nats_server", type=Path, help="path to a local nats-server")
    args = parser.parse_args()
    asyncio.run(collaborate(args.nats_server))


if __name__ == "__main__":
    main()
