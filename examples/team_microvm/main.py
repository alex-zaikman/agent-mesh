"""Ask a sandboxed Claude, Codex, and Claude team to reverse a string and review it."""

from __future__ import annotations

import asyncio
import os

from agentmesh import Team, claude, codex, microvm

codex_api_key = os.environ.get("CODEX_API_KEY") or os.environ.get("OPENAI_API_KEY")
if not codex_api_key:
    raise KeyError("CODEX_API_KEY")
provider_env = {
    "CODEX_API_KEY": codex_api_key,
    "ANTHROPIC_API_KEY": os.environ["ANTHROPIC_API_KEY"],
}


async def main() -> None:
    team = Team("factory", transcript=True, placement=microvm(), env=provider_env)
    team.add(
        "lead",
        claude(
            prompt=(
                "You lead.\n"
                "Ask developer to reverse the characters of the task text, "
                "then ask reviewer to review that reversed text.\n"
                "Reply to the host with only the reviewer reply."
            ),
            skills=["examples/team_microvm/echo-skill"],
        ),
        peers=["developer", "reviewer"],
    )
    team.add(
        "developer",
        codex(
            prompt=(
                "You reverse the task.\n"
                "Reverse the characters of the received task text and reply "
                "with only that reversed text."
            )
        ),
        peers=["lead", "reviewer"],
    )
    team.add(
        "reviewer",
        claude(
            prompt=(
                "You review the result.\n"
                "Reply with only ok: and a space, then the received text."
            )
        ),
        peers=["lead", "developer"],
    )
    team.entry("lead")
    try:
        print(await team.ask("reverse a string"))
    finally:
        await team.close()


asyncio.run(main())
