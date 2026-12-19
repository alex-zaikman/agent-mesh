"""Declare the team_ask graph with add and entry, then print the reply."""

from __future__ import annotations

import asyncio

from agentmesh import Team, ask


async def lead(task: str) -> str:
    written = await ask("developer", task)
    return await ask("reviewer", written)


async def developer(task: str) -> str:
    return task[::-1]


async def reviewer(task: str) -> str:
    return f"ok: {task}"


async def main() -> None:
    team = Team("factory")
    team.add("lead", lead, peers=["developer", "reviewer"])
    team.add("developer", developer, peers=["lead", "reviewer"])
    team.add("reviewer", reviewer, peers=["lead", "developer"])
    team.entry("lead")
    try:
        print(await team.ask("reverse a string"))
    finally:
        await team.close()


asyncio.run(main())
