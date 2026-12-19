"""Echo a task through a one-agent local team."""

from __future__ import annotations

import asyncio

from agentmesh import Team

team = Team("echo")


@team.agent()
async def echo(task: str) -> str:
    return task


async def main() -> None:
    try:
        print(await team.ask("hello"))
    finally:
        await team.close()


asyncio.run(main())
