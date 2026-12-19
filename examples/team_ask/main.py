"""Ask a three-agent local team to reverse a string and review the result."""

from __future__ import annotations

import asyncio

from agentmesh import Team, ask

team = Team("factory", transcript=True)


@team.entry
@team.agent(peers=["developer", "reviewer"])
async def lead(task: str) -> str:
    written = await ask("developer", task)
    return await ask("reviewer", written)


@team.agent(peers=["lead", "reviewer"])
async def developer(task: str) -> str:
    return task[::-1]


@team.agent(peers=["lead", "developer"])
async def reviewer(task: str) -> str:
    return f"ok: {task}"


async def main() -> None:
    try:
        print(await team.ask("reverse a string"))
    finally:
        await team.close()


asyncio.run(main())
