"""Own a public mesh over the pinned real broker."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from pydantic import RootModel
from sqlalchemy import event

from agentmesh.bridge import MessageKind
from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.contract.protocol import Refused, SendReceipt
from agentmesh.contract.trace import DeliveryContext, MessageRef
from agentmesh.logs.context import current_delivery
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import (
    Agent,
    AgentNotice,
    Mesh,
    NoticeKind,
    SpawnContract,
    StartedRuntime,
    open_mesh,
    presets,
)
from agentmesh.spawner import storage as storage_module
from agentmesh.spawner.revocation import confirm_revoked
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned


def assert_delivery_notice(
    event: AgentNotice, kind: NoticeKind, receipt: SendReceipt
) -> None:
    notice = event.notice
    assert notice.kind == kind
    assert event.trace_id == receipt.trace_id
    assert notice.envelope_id == receipt.message_id
    assert notice.task_id == receipt.task_id
    assert notice.operation_id == receipt.operation_id


@asynccontextmanager
async def hold_task_commit(mesh: Mesh) -> AsyncGenerator[asyncio.Event]:
    """Hold the task journal's transaction while compute remains available."""
    tasks = mesh._tasks
    engine = tasks._journal._engine
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    release = threading.Event()

    @event.listens_for(engine, "commit")
    def pause(_connection: object) -> None:
        loop.call_soon_threadsafe(entered.set)
        if not release.wait(HUNG_TEST_GUARD):
            raise TimeoutError("journal commit was not released")

    try:
        yield entered
    finally:
        release.set()
        # Remove only after the writer has returned from the listener.
        async with tasks._lock:
            event.remove(engine, "commit", pause)


@pytest.fixture
def broker_relay(monkeypatch: pytest.MonkeyPatch) -> BrokerRelay:
    """Route the real broker through a relay to control otherwise nondeterministic network events."""
    relay = BrokerRelay()
    monkeypatch.setattr(storage_module, "mesh_server", relay.open)
    return relay


@pytest.fixture
async def mesh() -> AsyncGenerator[Mesh]:
    """Run one mesh and retire any remaining launches at test exit."""
    async with open_mesh(pinned()) as running:
        yield running


def retirement_probe(mesh: Mesh, name: str) -> Callable[[], Awaitable[None]]:
    """Capture the exact trusted issuance and later verify it against real NATS."""
    directory = mesh._directory
    return partial(
        confirm_revoked,
        mesh._server,
        directory.credential(name),
        directory.operator_credential(),
    )


class Participant:
    """Expose the agent-side bridge and record turns on a real mesh."""

    def __init__(self, handle: Callable[[str], Awaitable[None]] | None = None) -> None:
        self.turns: asyncio.Queue[str] = asyncio.Queue()
        self.notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
        self.handle = handle
        self.client: BridgeClient
        self.messages: asyncio.Queue[DeliveryContext] = asyncio.Queue()

    async def spawn(
        self, mesh: Mesh, name: str, *, durable: bool = True, **options: Any
    ) -> Agent:
        self.mesh = mesh
        self.agent = await mesh.spawn(
            SpawnContract(name, durable=durable, **options),
            self.start,
            on_notice=self.notices.put_nowait,
        )
        return self.agent

    @asynccontextmanager
    async def start(self, path: Path) -> AsyncGenerator[StartedRuntime]:
        self.path = path

        async def invoke(message: RootModel[str]) -> None:
            delivery = current_delivery()
            if delivery is None:
                raise RuntimeError("participant received a turn without a delivery")
            self.messages.put_nowait(delivery)
            self.turns.put_nowait(message.root)
            if self.handle is not None:
                await self.handle(message.root)

        async with (
            connect(path) as self.client,
            InProcessRuntime(RootModel[str], invoke) as runtime,
        ):
            yield StartedRuntime(runtime)

    async def send(
        self, target: str, text: str, **options: Any
    ) -> SendReceipt | Refused:
        if target == self.agent.name:
            options.setdefault("conversation", presets.notification())
        return await self.mesh.start_task(
            self.agent, target, RootModel(text), **options
        )

    async def reply(
        self,
        parent: MessageRef,
        kind: MessageKind,
        text: str,
        *,
        operation_id: UUID | None = None,
    ) -> SendReceipt | Refused:
        return await self.client.reply(
            kind, RootModel(text), parent=parent, operation_id=operation_id
        )

    async def delegate(
        self,
        parent: MessageRef,
        target: str,
        text: str,
        *,
        operation_id: UUID | None = None,
    ) -> SendReceipt | Refused:
        return await self.client.delegate(
            target, RootModel(text), parent=parent, operation_id=operation_id
        )

    async def next(self) -> str:
        return await asyncio.wait_for(self.turns.get(), HUNG_TEST_GUARD)
