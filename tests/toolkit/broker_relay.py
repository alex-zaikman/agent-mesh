"""Relay connections to a real broker and allow a test to drop one link."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import replace

from agentmesh.broker.server import HOST, RunningServer, ServerConfig, local_server
from tests.toolkit.ports import ANY_FREE_PORT

RELAY_CHUNK_BYTES = 64 * 1024


class BrokerRelay:
    """Forward TCP traffic without interpreting the NATS protocol."""

    def __init__(self) -> None:
        self._lost: asyncio.Event | None = None
        self._connections: asyncio.Queue[asyncio.StreamWriter] = asyncio.Queue()

    def lose_next_response(self) -> asyncio.Event:
        """Arm while a single idle connection awaits a single broker response."""
        self._lost = asyncio.Event()
        return self._lost

    def _drop(self) -> bool:
        if self._lost is None:
            return False
        self._lost.set()
        self._lost = None
        return True

    async def drop_next(self) -> None:
        """Disconnect the first connection the test has yet to claim."""
        writer = await self._connections.get()
        writer.transport.abort()

    @asynccontextmanager
    async def open(self, config: ServerConfig) -> AsyncIterator[RunningServer]:
        """Keep the real broker and relay alive for the mesh lifetime."""
        async with local_server(config) as broker, asyncio.TaskGroup() as sessions:

            def accept(
                reader: asyncio.StreamReader, writer: asyncio.StreamWriter
            ) -> None:
                self._connections.put_nowait(writer)
                sessions.create_task(_relay(reader, writer, broker.port, self._drop))

            listener = await asyncio.start_server(accept, HOST, ANY_FREE_PORT)
            port = listener.sockets[0].getsockname()[1]
            async with listener:
                try:
                    yield replace(broker, url=f"nats://{HOST}:{port}")
                finally:
                    listener.close()
                    listener.abort_clients()


async def _relay(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    port: int,
    drop: Callable[[], bool],
) -> None:
    try:
        upstream, remote = await asyncio.open_connection(HOST, port)
        try:
            async with asyncio.TaskGroup() as pipes:
                pipes.create_task(_forward(reader, remote))
                pipes.create_task(_forward(upstream, writer, drop))
        finally:
            remote.close()
            with suppress(OSError):
                await remote.wait_closed()
    finally:
        writer.close()
        with suppress(OSError):
            await writer.wait_closed()


async def _forward(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    drop: Callable[[], bool] | None = None,
) -> None:
    try:
        while data := await reader.read(RELAY_CHUNK_BYTES):
            if drop and drop():
                continue
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()
