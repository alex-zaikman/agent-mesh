"""Connections to a test's JetStream server."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, Protocol

import pytest

from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import Connection, connect
from agentmesh.spawner import Mesh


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
