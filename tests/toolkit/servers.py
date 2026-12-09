"""Server configurations for the pinned binary, and the server fixtures.

Each fixture gives its test a ready server of its own, on a port the server
chose, so tests in parallel and in any order never collide.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest

from agentmesh.broker.server import RunningServer, ServerConfig, local_server
from tests.toolkit.binary import NATS_SERVER


def pinned(**fields: Any) -> ServerConfig:
    """Return a configuration for the pinned binary, with any field replaced."""
    return ServerConfig(**{"executable": NATS_SERVER, **fields})


async def hold_open(
    config: ServerConfig, opened: asyncio.Future[RunningServer]
) -> None:
    """Run a server, report it or its start failure through `opened`, and
    hold it until cancelled."""
    try:
        async with local_server(config) as server:
            opened.set_result(server)
            await asyncio.Event().wait()
    except Exception as error:
        if not opened.done():
            opened.set_exception(error)
        raise


@pytest.fixture
async def nats_server() -> AsyncIterator[RunningServer]:
    """Return a ready server for the length of the test."""
    async with local_server(pinned()) as server:
        yield server


@pytest.fixture
async def jetstream_server() -> AsyncIterator[RunningServer]:
    """Return a ready server with JetStream for the length of the test."""
    async with local_server(pinned(jetstream=True)) as server:
        yield server
