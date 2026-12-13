"""Cursor Agent print mode with a dedicated workspace."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from agentmesh.runtimes.harness.api import (
    Command,
    Harness,
    Launch,
    ModelName,
    private_file,
    result_session,
)
from agentmesh.runtimes.harness.runner import invoke
from agentmesh.runtimes.launch import Child


class Cursor(Harness):
    profile_dirs = (("CURSOR_CONFIG_DIR", ".cursor"),)
    model: ModelName | None = None

    @asynccontextmanager
    async def bind(self, launch: Launch) -> AsyncGenerator[Command]:
        directory = launch.workspace / ".cursor"
        directory.mkdir(mode=0o700, exist_ok=True)
        args = ["-p", "--output-format", "json", "--workspace", str(launch.workspace)]
        if self.model:
            args.extend(("--model", self.model))

        def arguments(previous: str | None) -> tuple[str, ...]:
            return tuple(args) + (("--resume", previous) if previous else ())

        with (
            private_file(launch.workspace / "AGENTS.md", launch.role),
            private_file(directory / "mcp.json", launch.mcp_config()),
        ):
            approval = Child(
                (str(launch.executable), "mcp", "enable", "mesh"),
                launch.env,
                2,
                cwd=launch.workspace,
                group=True,
            )
            await invoke(approval, b"")
            yield Command(arguments, result_session)
