"""Drive supervised turns at the runtime and broker boundaries."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path

from pydantic import RootModel

from agentmesh.bus.client import Connection
from agentmesh.contract.envelope import Envelope, encode_envelope
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.runtimes.runtime import Runtime
from agentmesh.sidecar.generation import RuntimeFactory, StartedRuntime
from tests.toolkit.messages import an_envelope


def launch(runtime: Runtime, *, context_lost: bool = False) -> RuntimeFactory:
    """Start and stop a supplied runtime as a supervised generation."""

    @asynccontextmanager
    async def factory(_path: Path) -> AsyncGenerator[StartedRuntime]:
        async with runtime:
            yield StartedRuntime(runtime, context_lost)

    return factory


async def publish(broker: Connection, *messages: Envelope) -> None:
    """Put envelopes on the real broker in the supplied order."""
    for message in messages:
        await broker.publish(message.target, encode_envelope(message))
    await broker.flush()


def work(target: str, payload: str) -> Envelope:
    """Encode a turn payload for the test's in-process handler."""
    return an_envelope(target=target, payload=json.dumps(payload))


class HeldTurns:
    """Observe real in-process turns and release each on demand."""

    def __init__(self) -> None:
        self.started: asyncio.Queue[str] = asyncio.Queue()
        self.release = asyncio.Semaphore(0)
        self.active = 0
        self.max_active = 0
        self.runtime = InProcessRuntime(RootModel[str], self._handle)

    async def _handle(self, message: RootModel[str]) -> None:
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        self.started.put_nowait(message.root)
        try:
            await self.release.acquire()
        finally:
            self.active -= 1

    async def finish(self, count: int) -> list[str]:
        """Observe and allow the next count of turns to complete."""
        result = []
        for _ in range(count):
            result.append(await self.started.get())
            self.release.release()
        return result


class SettlingRuntime(Runtime):
    """A custom runtime whose wake can finish normally after handling cancellation."""

    def __init__(self, handler: Callable[[str], Awaitable[None]]) -> None:
        self._handler = handler

    async def start(self) -> None:
        pass

    async def wake(self, payload: str) -> None:
        await self._handler(payload)

    async def stop(self) -> None:
        pass
