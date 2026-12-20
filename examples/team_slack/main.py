"""Steer a declared local team from an owner Slack DM."""

from __future__ import annotations

import asyncio

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from agentmesh import Team, ask
from agentmesh.steering.slack import Slack


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore", env_ignore_empty=True, hide_input_in_errors=True
    )
    slack_app_id: str
    slack_workspace_id: str
    slack_owner_id: str
    slack_app_token: SecretStr
    slack_bot_token: SecretStr


team = Team("factory")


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
    settings = Settings()
    try:
        async with Slack(
            app=settings.slack_app_id,
            workspace=settings.slack_workspace_id,
            owner=settings.slack_owner_id,
            app_token=settings.slack_app_token.get_secret_value(),
            bot_token=settings.slack_bot_token.get_secret_value(),
        ) as chat:
            print("Slack team ready. Send the bot a DM.", flush=True)
            await team.steer(chat, owner=settings.slack_owner_id)
    finally:
        await team.close()


asyncio.run(main())
