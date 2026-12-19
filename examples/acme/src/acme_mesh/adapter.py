"""A customer-owned CLI protocol with custom input and session results."""

from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Literal

from agentmesh.contract.trace import DeliveryContext
from agentmesh.runtimes.harness.api import TurnResult
from agentmesh.spawner import Command, Harness, Launch


def _input(delivery: DeliveryContext, payload: str) -> bytes:
    return json.dumps(
        {"context": delivery.model_dump(mode="json"), "text": payload}
    ).encode()


def _session(output: bytes) -> TurnResult:
    result = json.loads(output)
    if result["ok"] is not True:
        raise ValueError("Acme turn failed")
    return TurnResult(result["session"], {})


class Acme(Harness):
    mode: Literal["quick", "thorough"] = "quick"

    @asynccontextmanager
    async def bind(self, launch: Launch) -> AsyncGenerator[Command]:
        config = launch.config_dir / "mesh.json"
        config.write_text(launch.mcp_config())

        def arguments(previous: str | None) -> tuple[str, ...]:
            args = ("--mode", self.mode, "--mesh", str(config), "--role", launch.role)
            return args + (("--resume", previous) if previous else ())

        yield Command(arguments, _session, _input)
