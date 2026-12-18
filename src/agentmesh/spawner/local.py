"""Run a trusted Python function as an agent on the launcher's side."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import asynccontextmanager
from pathlib import Path

from agentmesh.runtimes.handler import require_async_handler
from agentmesh.runtimes.lifecycle import Lifecycle
from agentmesh.sidecar.generation import LocalFactory, StartedRuntime


def on_text(handler: Callable[[str], Coroutine[object, object, None]]) -> LocalFactory:
    """Spawn an agent that awaits `handler` with the text of each message."""
    require_async_handler(handler)

    @asynccontextmanager
    async def start(_socket: Path) -> AsyncGenerator[StartedRuntime]:
        async with Lifecycle(handler) as runtime:
            yield StartedRuntime(runtime)

    return start
