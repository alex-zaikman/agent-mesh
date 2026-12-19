"""A writer's draft reaches the publisher only through the reviewer.

Three Python agents on one machine. Run `agent-mesh setup` once, then this file.
"""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path

from agentmesh.spawner import (
    BridgeClient,
    Kind,
    Refused,
    ServerConfig,
    SpawnContract,
    on_text,
    open_mesh,
    presets,
    ready_server,
)

WRITER = SpawnContract("writer", can_talk_to=("reviewer",))
REVIEWER = SpawnContract("reviewer", can_talk_to=("writer", "publisher"))
PUBLISHER = SpawnContract("publisher")


async def publish_through_review(server: Path, draft: str) -> str:
    verdict: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    async def hear(reply: str) -> None:
        verdict.set_result(reply)

    async def review(text: str, bridge: BridgeClient) -> None:
        await bridge.delegate(PUBLISHER.name, text)
        await bridge.reply(Kind.RESULT, "approved")

    async def publish(text: str) -> None:
        print(f"published: {text}")

    async with open_mesh(ServerConfig(executable=server)) as mesh:
        writer = await mesh.spawn(WRITER, on_text(hear))
        await mesh.spawn(REVIEWER, on_text(review))
        await mesh.spawn(PUBLISHER, on_text(publish))

        shortcut = await mesh.start_task(writer, PUBLISHER.name, draft)
        if not isinstance(shortcut, Refused):
            raise RuntimeError("the writer reached the publisher directly")  # noqa: TRY004 - domain check
        print(f"writer → publisher refused: {shortcut.code}")

        # can_talk_to lets the reviewer reach the publisher; this grant lets it
        # hand part of this task on.
        await mesh.start_task(
            writer,
            REVIEWER.name,
            draft,
            delegates={REVIEWER.name: presets.notification()},
        )
        async with asyncio.timeout(10):
            return await verdict


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "nats_server", type=Path, nargs="?", help="default: the managed nats-server"
    )
    parser.add_argument("--draft", default="Hello, Ada!", help="text to publish")
    args = parser.parse_args()
    server = args.nats_server or ready_server()
    print(f"reviewer: {asyncio.run(publish_through_review(server, args.draft))}")


if __name__ == "__main__":
    main()
