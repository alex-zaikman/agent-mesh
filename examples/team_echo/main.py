"""Echo a task through a one-agent local team."""

from __future__ import annotations

import asyncio

from agentmesh import Team

team = Team("echo")


@team.agent()
async def echo(task: str) -> str:
    return task


async def main() -> None:
    print(await team.ask("hello"))


asyncio.run(main())
