"""Codex exec JSON Lines."""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Literal

from tachles.runtimes.harness.api import (
    Command,
    Harness,
    Launch,
    ModelName,
    TurnResult,
)

MESH_SERVER = "mcp_servers.mesh"


def _session(output: bytes) -> TurnResult:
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
    return TurnResult(threads[0], events[-1].get("usage") or {})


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
            f"{MESH_SERVER}.command": launch.shim[0],
            f"{MESH_SERVER}.args": launch.shim[1:],
            f"{MESH_SERVER}.enabled_tools": launch.tools,
            f"{MESH_SERVER}.required": True,
        }
        # Only the tools granted to this launch can run unattended.
        for tool in launch.tools:
            settings[f"{MESH_SERVER}.tools.{tool}.approval_mode"] = "approve"
        if self.reasoning_effort:
            settings["model_reasoning_effort"] = self.reasoning_effort
        server = ["app-server"]
        if self.model:
            server.extend(("-c", "model=" + json.dumps(self.model)))
        for key, value in settings.items():
            option = ("-c", key + "=" + json.dumps(value, ensure_ascii=False))
            args.extend(option)
            server.extend(option)

        if endpoint := launch.agent_telemetry_endpoint:
            for key, signal in (("exporter", "logs"), ("trace_exporter", "traces")):
                url = json.dumps(f"{endpoint.rstrip('/')}/v1/{signal}")
                args.extend(
                    (
                        "-c",
                        f'otel.{key}={{otlp-http={{endpoint={url},protocol="binary"}}}}',
                    )
                )

        def arguments(previous: str | None) -> tuple[str, ...]:
            if previous:
                return ("exec", "resume", *args, previous, "-")
            return ("exec", *args, "-")

        yield Command(arguments, _session, server_args=tuple(server), propagate=True)
