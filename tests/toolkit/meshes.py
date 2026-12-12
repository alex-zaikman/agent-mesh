"""Own a public mesh over the pinned real broker."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from typing import Any

import pytest
from pydantic import RootModel

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.contract.protocol import SendReceipt
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import (
    Agent,
    AgentNotice,
    Mesh,
    SpawnContract,
    StartedRuntime,
    open_mesh,
)
from agentmesh.spawner import mesh as mesh_module
from agentmesh.spawner.revocation import confirm_revoked
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned


@pytest.fixture
def broker_relay(monkeypatch: pytest.MonkeyPatch) -> BrokerRelay:
    """Route the real broker through a relay to control otherwise nondeterministic network events."""
    relay = BrokerRelay()
    monkeypatch.setattr(mesh_module, "local_server", relay.open)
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

    async def spawn(
        self, mesh: Mesh, name: str, *, durable: bool = True, **options: Any
    ) -> Agent:
        return await mesh.spawn(
            SpawnContract(name, durable=durable, **options),
            self.start,
            on_notice=self.notices.put_nowait,
        )

    @asynccontextmanager
    async def start(self, path: Path) -> AsyncGenerator[StartedRuntime]:
        self.path = path

        async def invoke(message: RootModel[str]) -> None:
            self.turns.put_nowait(message.root)
            if self.handle is not None:
                await self.handle(message.root)

        async with (
            connect(path) as self.client,
            InProcessRuntime(RootModel[str], invoke) as runtime,
        ):
            yield StartedRuntime(runtime)

    async def send(self, target: str, text: str, **options: Any) -> SendReceipt:
        return await self.client.send_model(target, RootModel(text), **options)

    async def next(self) -> str:
        return await asyncio.wait_for(self.turns.get(), HUNG_TEST_GUARD)
