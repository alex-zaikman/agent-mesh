"""Codex exec JSON Lines."""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Literal

from agentmesh.runtimes.harness.api import Command, Harness, Launch, ModelName


def _session(output: bytes) -> str:
    events = [json.loads(line) for line in output.splitlines() if line.strip()]
    threads = [
        event["thread_id"] for event in events if event["type"] == "thread.started"
    ]
    if (
        len(threads) != 1
        or events[-1]["type"] != "turn.completed"
        or any(e["type"] == "turn.failed" for e in events)
    ):
        raise ValueError("incomplete codex turn")
    return threads[0]


class Codex(Harness):
    command = "codex"
    profile_dirs = (("CODEX_HOME", ".codex"),)
    model: ModelName | None = None
    reasoning_effort: (
        Literal["none", "minimal", "low", "medium", "high", "xhigh"] | None
    ) = None

    @asynccontextmanager
    async def bind(self, launch: Launch) -> AsyncGenerator[Command]:
        args = ["--json", "--ignore-user-config", "--skip-git-repo-check"]
        if self.model:
            args.extend(("--model", self.model))
        settings = {
            "developer_instructions": launch.role,
            "mcp_servers.mesh.command": launch.shim[0],
            "mcp_servers.mesh.args": launch.shim[1:],
            "mcp_servers.mesh.enabled_tools": launch.tools,
            "mcp_servers.mesh.required": True,
        }
        # Only the tools granted to this launch can run unattended.
        for tool in launch.tools:
            settings[f"mcp_servers.mesh.tools.{tool}.approval_mode"] = "approve"
        if self.reasoning_effort:
            settings["model_reasoning_effort"] = self.reasoning_effort
        server = ["app-server"]
        if self.model:
            server.extend(("-c", "model=" + json.dumps(self.model)))
        for key, value in settings.items():
            option = ("-c", key + "=" + json.dumps(value, ensure_ascii=False))
            args.extend(option)
            server.extend(option)

        def arguments(previous: str | None) -> tuple[str, ...]:
            if previous:
                return ("exec", "resume", *args, previous, "-")
            return ("exec", *args, "-")

        yield Command(arguments, _session, server_args=tuple(server))
