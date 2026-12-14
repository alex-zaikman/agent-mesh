"""Run the owner manager with the Slack and MCP extras.

Use absolute paths and dedicated, trusted Codex profiles under
ROOT/{manager,worker}/state/home/.codex. Configure a single-workspace Slack
app with Socket Mode (connections:write), interactivity, a writable Messages
tab, message.im events and the im:history and chat:write bot scopes.
Wait for the ready message, then DM the bot and continue in the thread.
Only creation of a small .txt file at workspace root is eligible for
one-time native approval.
"""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from agentmesh.spawner import (
    HarnessConfig,
    HarnessProfile,
    Manager,
    ServerConfig,
    open_mesh,
)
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


async def run(server: Path, cli: Path, shim: Path, root: Path) -> None:
    settings = Settings()

    def config(name: str) -> HarnessConfig:
        directory = root / name
        return HarnessConfig(
            executable=cli,
            shim=shim,
            workspace=directory / "work",
            state_dir=directory / "state",
            env={},
            role="Use mesh tools to reply. Keep owner-facing messages under 3000 characters.",
            native_approvals=True,
        )

    profile = HarnessProfile(
        harness="codex",
        configure=lambda _: config("worker"),
        accepts=lambda provider: not provider.model_dump(exclude_none=True),
    )
    async with (
        open_mesh(ServerConfig(executable=server)) as mesh,
        Slack(
            app=settings.slack_app_id,
            workspace=settings.slack_workspace_id,
            owner=settings.slack_owner_id,
            app_token=settings.slack_app_token.get_secret_value(),
            bot_token=settings.slack_bot_token.get_secret_value(),
        ) as chat,
    ):
        manager = Manager(
            mesh,
            chat,
            settings.slack_owner_id,
            config("manager"),
            profiles={"codex": profile},
            workers=frozenset({"worker"}),
        )
        print("Slack manager ready. Send the bot a DM.", flush=True)
        await manager.run()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("server", "cli", "shim", "root"):
        parser.add_argument(name, type=Path)
    asyncio.run(run(**vars(parser.parse_args())))
