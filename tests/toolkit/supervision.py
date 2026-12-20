"""Drive supervised turns at the runtime and broker boundaries."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from unittest.mock import ANY
from uuid import UUID, uuid7

from pydantic import RootModel

from agentmesh.contract.conversation import Status
from agentmesh.contract.protocol import Received, SendReceipt
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.runtimes.runtime import Runtime
from agentmesh.sidecar.generation import RuntimeFactory, StartedRuntime
from tests.toolkit.messages import received


def launch(runtime: Runtime, *, context_lost: bool = False) -> RuntimeFactory:
    """Start and stop a supplied runtime as a supervised generation."""

    @asynccontextmanager
    async def factory(_path: Path) -> AsyncGenerator[StartedRuntime]:
        async with runtime:
            yield StartedRuntime(runtime, context_lost)

    return factory


@dataclass
class Work:
    target: str
    payload: str
    trace_id: UUID = field(default_factory=uuid7)
    receipt: SendReceipt = field(init=False)

    @property
    def id(self) -> UUID:
        return self.receipt.message_id

    def expected(self) -> Received:
        return received(
            id=self.id,
            sender="observer",
            target=self.target,
            payload=self.payload,
            trace_id=self.trace_id,
            task_id=self.receipt.task_id,
            operation_id=self.receipt.operation_id,
            kind="notice",
            done=True,
            status=Status.CLOSED,
        ).model_copy(update={"conversation_id": ANY})

    def context(self) -> dict:
        return {
            "message_id": str(self.id),
            "sender": "observer",
            "task_id": str(self.receipt.task_id),
            "operation_id": str(self.receipt.operation_id),
            "conversation_id": ANY,
            "kind": "notice",
            "hops": 0,
            "status": "closed",
            "actions": [],
            "delivery_attempt": 1,
            "in_reply_to": None,
            "grant": None,
        }


def work(target: str, payload: str) -> Work:
    return Work(target, json.dumps(payload))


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
