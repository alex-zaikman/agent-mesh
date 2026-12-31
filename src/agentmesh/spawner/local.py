"""Run a trusted Python function as an agent on the launcher's side."""

from __future__ import annotations

import inspect
import logging
from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.bridge.errors import BridgeClosed, SendUnconfirmed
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


def _cut_short(error: Exception, bridge: BridgeClient) -> bool:
    """Report whether the turn failed only because its connection closed.

    Shutdown reaches a handler this way. So does reusing a bridge that the
    handler closed by cancelling its own request; the type does not tell them
    apart.
    """
    reason = error.reason if isinstance(error, SendUnconfirmed) else error
    return bridge.closed and isinstance(reason, BridgeClosed)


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
                except Exception as error:
                    # A notice keeps no traceback.
                    if bridge is None or not _cut_short(error, bridge):
                        logger.warning("handler failed", exc_info=True)
                    raise

            runtime = await stack.enter_async_context(Lifecycle(turn))
            yield StartedRuntime(runtime)

    return start
