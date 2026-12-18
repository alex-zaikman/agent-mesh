"""Run a trusted Python function as an agent on the launcher's side."""

from __future__ import annotations

import inspect
import logging
from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.runtimes.handler import require_async_handler
from agentmesh.runtimes.lifecycle import Lifecycle
from agentmesh.sidecar.generation import LocalFactory, StartedRuntime

logger = logging.getLogger(__name__)

type Turn = Coroutine[object, object, None]
type TextHandler = Callable[[str], Turn] | Callable[[str, BridgeClient], Turn]

# Keyword-only options, such as those `functools.partial` binds, are not a
# request for the bridge.
_POSITIONAL = (
    inspect.Parameter.POSITIONAL_ONLY,
    inspect.Parameter.POSITIONAL_OR_KEYWORD,
)


def on_text(handler: TextHandler) -> LocalFactory:
    """Spawn an agent that awaits `handler` with the text of each message.

    A handler with a second positional parameter also gets the agent's bridge,
    so it can reply or delegate.
    """
    require_async_handler(handler)
    parameters = inspect.signature(handler).parameters.values()
    wants_bridge = sum(p.kind in _POSITIONAL for p in parameters) > 1

    @asynccontextmanager
    async def start(socket: Path) -> AsyncGenerator[StartedRuntime]:
        async with AsyncExitStack() as stack:
            bridge = (
                await stack.enter_async_context(connect(socket))
                if wants_bridge
                else None
            )

            async def turn(text: str) -> None:
                try:
                    await (handler(text) if bridge is None else handler(text, bridge))  # pyrefly: ignore[bad-argument-count, missing-argument]
                except Exception:
                    # A notice keeps no traceback. A closed bridge means the
                    # agent is shutting down, which is not a handler bug.
                    if bridge is None or not bridge.closed:
                        logger.warning("handler failed", exc_info=True)
                    raise

            runtime = await stack.enter_async_context(Lifecycle(turn))
            yield StartedRuntime(runtime)

    return start
