"""Ask a mixed Python and harness team to reverse a string and review it."""

from __future__ import annotations

import asyncio
import os

from agentmesh import Team, ask, codex, cursor

provider_env = {
    "CODEX_API_KEY": os.environ["CODEX_API_KEY"],
    "ANTHROPIC_API_KEY": os.environ["ANTHROPIC_API_KEY"],
    "CURSOR_API_KEY": os.environ["CURSOR_API_KEY"],
}


async def lead(task: str) -> str:
    written = await ask("developer", task)
    return await ask("reviewer", written)


async def main() -> None:
    team = Team("factory", env=provider_env)
    team.add("lead", lead, peers=["developer", "reviewer"])
    team.add(
        "developer",
        codex(prompt="You reverse the task."),
        peers=["lead", "reviewer"],
    )
    team.add(
        "reviewer",
        cursor(prompt="You review the result."),
        peers=["lead", "developer"],
    )
    team.entry("lead")
    try:
        print(await team.ask("reverse a string"))
    finally:
        await team.close()


asyncio.run(main())
