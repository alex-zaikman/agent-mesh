"""Drive real JetStream INFO requests one poll at a time."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from agentmesh.bus.consumers import Consumer
from agentmesh.contract.subjects import MESH_STREAM
from agentmesh.spawner import Mesh, SpawnContract
from agentmesh.spawner.advisories import monitor
from tests.toolkit.streams import issued_connection


class PollGate:
    def __init__(self) -> None:
        self.completed = asyncio.Event()
        self._resume = asyncio.Event()

    async def wait(self, interval: float) -> None:
        self.completed.set()
        await self._resume.wait()
        self._resume.clear()

    async def refresh(self) -> None:
        self.completed.clear()
        self._resume.set()
        await self.completed.wait()


@asynccontextmanager
async def controlled_polls(mesh: Mesh) -> AsyncGenerator[PollGate]:
    gate = PollGate()
    async with monitor(
        True, mesh._server.url, mesh._directory, wait_for_poll=gate.wait
    ):
        await gate.completed.wait()
        yield gate


@asynccontextmanager
async def manual_consumer(mesh: Mesh, name: str) -> AsyncGenerator[Consumer]:
    """Use normal pull permissions while the scenario controls settlement."""
    if mesh._durables is None:
        raise ValueError("manual pull requires JetStream")
    contract = SpawnContract(name, durable=True)
    credential = await mesh._directory.issue(contract)
    try:
        (durable,) = await mesh._durables.provision(contract, credential)
        async with issued_connection(mesh, name) as bus:
            yield Consumer(bus, MESH_STREAM, durable)
    finally:
        await mesh._directory.revoke(credential)
