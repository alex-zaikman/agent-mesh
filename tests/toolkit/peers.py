"""Loopback peers that stand in for a server's side of a connection."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator

from agentmesh.broker.server import HOST
from tests.toolkit.ports import ANY_FREE_PORT


@contextlib.asynccontextmanager
async def greeting_peer(greeting: bytes) -> AsyncIterator[int]:
    """Yield the port of a peer that sends `greeting` to each connection, then closes it."""

    async def greet(_: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(greeting)
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    peer = await asyncio.start_server(greet, HOST, ANY_FREE_PORT)
    async with peer:
        yield peer.sockets[0].getsockname()[1]
