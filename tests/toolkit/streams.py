"""Connections to a test's JetStream server."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, Protocol

import pytest

from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import Connection, _jetstream, connect
from agentmesh.contract.subjects import MESH_STREAM
from agentmesh.spawner import Agent, Mesh
from tests.toolkit.processes import HUNG_TEST_GUARD


class OpenJetStream(Protocol):
    """Opens a connection to this test's JetStream server."""

    def __call__(self, **kwargs: Any) -> AbstractAsyncContextManager[Connection]: ...


class ServerConnections:
    """Connections to one test's JetStream server."""

    def __init__(self, url: str) -> None:
        self._url = url

    @asynccontextmanager
    async def __call__(self, **kwargs: Any) -> AsyncIterator[Connection]:
        async with connect(self._url, **kwargs) as connection:
            yield connection


@pytest.fixture
def jetstream(jetstream_server: RunningServer) -> OpenJetStream:
    """Return connections to this test's JetStream server."""
    return ServerConnections(jetstream_server.url)


@asynccontextmanager
async def issued_connection(mesh: Mesh, name: str) -> AsyncIterator[Connection]:
    """Exercise the actual broker permissions issued for a running worker."""
    credential = mesh._directory.credential(name)
    async with connect(
        mesh._server.url,
        user=credential.user,
        password=credential.password,
        inbox_prefix=credential.inbox_prefix,
    ) as connection:
        yield connection


async def consumer_state(mesh: Mesh, agent: Agent, ack: int, pending: int) -> None:
    """Wait for confirmed delivery and acknowledgment by provisioned name."""
    operator = mesh._directory.operator_credential()
    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        connect(
            mesh._server.url,
            user=operator.user,
            password=operator.password,
            inbox_prefix=operator.inbox_prefix,
        ) as connection,
    ):
        js = _jetstream(connection, 5)
        (name,) = agent._launch._consumers
        while True:
            info = await js.consumer_info(MESH_STREAM, name)
            if (
                info.ack_floor.consumer_seq,
                info.delivered.consumer_seq,
                info.num_pending,
                info.num_ack_pending,
            ) == (ack, ack, pending, 0):
                return
