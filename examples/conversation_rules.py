"""Allow one clarification and show why a courtesy reply gets blocked."""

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


def reply_to(kind: str, text: str) -> tuple[str, str]:
    match kind:
        case "request":
            return "question", "Who is it for?"
        case "question":
            return "answer", "Ada"
        case "answer":
            return "result", f"Hello, {text}!"
        case "result":
            # Deliberately try to reply after the conversation has closed.
            return "thanks", "Thanks!"
        case _:
            raise ValueError(f"Unexpected message kind {kind}")


async def collaborate(executable: Path) -> None:
    requester = SpawnContract("requester", can_talk_to=("worker",))
    worker = SpawnContract("worker", can_talk_to=(requester.name,))
    loop = asyncio.get_running_loop()
    finished: asyncio.Future[tuple[str, SendReceipt | Refused]] = loop.create_future()

    @asynccontextmanager
    async def start(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with connect(path) as bridge:

            @in_process(Message)
            async def handle(message: Message) -> None:
                delivery = current_delivery()
                assert delivery is not None
                replies = ", ".join(action.kind for action in delivery.actions)
                print(
                    f"{delivery.sender} [{delivery.kind}] {message.text}  |  replies = {replies or 'none'}"
                )

                kind, text = reply_to(delivery.kind, message.text)
                reply = await bridge.reply(kind, Message(text=text))
                if kind == "thanks" or isinstance(reply, Refused):
                    finished.set_result((kind, reply))

            async with handle:
                yield StartedRuntime(handle)

    async with open_mesh(ServerConfig(executable=executable)) as mesh:
        async with asyncio.timeout(10):
            await mesh.spawn(worker, start)
            author = await mesh.spawn(requester, start)
            opened = await mesh.start_task(
                author,
                worker.name,
                Message(text="Write a greeting."),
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
