"""Cursor Agent print mode with a dedicated workspace."""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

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

_DIRECTORY = Path(".cursor")
_ROLE = Path("AGENTS.md")
_PERMISSIONS = _DIRECTORY / "cli.json"
_MCP = _DIRECTORY / "mcp.json"


class Cursor(Harness):
    command = "cursor-agent"
    workspace_files = (_ROLE, _PERMISSIONS, _MCP)
    profile_dirs = (("CURSOR_CONFIG_DIR", ".cursor"),)
    model: ModelName | None = None

    @asynccontextmanager
    async def bind(self, launch: Launch) -> AsyncGenerator[Command]:
        # MCP enable uses the physical cwd as the workspace identity.
        workspace = launch.workspace.resolve(strict=True)
        (workspace / _DIRECTORY).mkdir(mode=0o700, exist_ok=True)
        args = [
            "-p",
            "--output-format",
            "json",
            "--workspace",
            str(workspace),
            "--approve-mcps",
        ]
        if launch.trust_workspace is True:
            args.append("--trust")
        if self.model:
            args.extend(("--model", self.model))

        def arguments(previous: str | None) -> tuple[str, ...]:
            return tuple(args) + (("--resume", previous) if previous else ())

        permissions = {
            "deny": [],
            "allow": [f"Mcp(mesh:{name})" for name in launch.tools],
        }
        with (
            private_file(
                workspace / _PERMISSIONS, json.dumps({"permissions": permissions})
            ),
            private_file(workspace / _ROLE, launch.role),
            private_file(workspace / _MCP, launch.mcp_config()),
        ):
            approval = Child(
                (str(launch.executable), "mcp", "enable", "mesh"),
                launch.env,
                2,
                cwd=workspace,
                group=True,
            )
            await invoke(approval, b"")
            yield Command(arguments, result_session)
