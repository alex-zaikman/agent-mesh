"""Claude Code print mode."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Literal

from pydantic import Field

from agentmesh.contract.storage import Op
from agentmesh.contract.team import DESTINATIONS, PARTICIPANTS, WAIT_TOOL, Action
from agentmesh.runtimes.harness.api import (
    Command,
    Harness,
    Launch,
    ModelName,
    result_session,
)
from agentmesh.runtimes.launch import CLAUDE_ENHANCED_PREFIX, CLAUDE_TELEMETRY


class ClaudeCode(Harness):
    command = "claude"
    profile_dirs = (("CLAUDE_CONFIG_DIR", ".claude"),)
    model: ModelName | None = None
    effort: Literal["low", "medium", "high", "xhigh", "max"] | None = None
    max_budget_usd: float | None = Field(default=None, gt=0)

    @asynccontextmanager
    async def bind(self, launch: Launch) -> AsyncGenerator[Command]:
        role = launch.config_dir / "role"
        role.write_text(launch.role)
        config = launch.config_dir / "mcp.json"
        config.write_text(launch.mcp_config())
        args = [
            "-p",
            "--output-format",
            "json",
            "--strict-mcp-config",
            "--mcp-config",
            str(config),
            "--append-system-prompt-file",
            str(role),
            "--system-prompt-snapshot",
            "off",
            "--tools",
            "Skill" if launch.skills else "",
        ]
        for key, value in self.model_dump(exclude_none=True).items():
            args.extend(("--" + key.replace("_", "-"), str(value)))
        denied = {WAIT_TOOL, PARTICIPANTS, DESTINATIONS, *Action, *Op}.difference(
            launch.tools
        )
        for flag, tools in (
            ("--allowedTools", launch.tools),
            ("--disallowedTools", sorted(denied)),
        ):
            args.extend((flag, ",".join("mcp__mesh__" + tool for tool in tools)))

        def arguments(previous: str | None) -> tuple[str, ...]:
            return tuple(args) + (("--resume", previous) if previous else ())

        env = {}
        if endpoint := launch.agent_telemetry_endpoint:
            env = {
                CLAUDE_TELEMETRY: "1",
                f"{CLAUDE_ENHANCED_PREFIX}_BETA": "1",
                "OTEL_EXPORTER_OTLP_ENDPOINT": endpoint,
                "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
                "OTEL_TRACES_EXPORTER": "otlp",
                "OTEL_LOGS_EXPORTER": "otlp",
                "OTEL_METRICS_EXPORTER": "otlp",
            }
        yield Command(arguments, result_session, propagate=True, telemetry_env=env)
