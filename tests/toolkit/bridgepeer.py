"""A Unix peer for exercising bridge requests and replies."""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncGenerator, Coroutine, Iterator
from contextlib import asynccontextmanager, contextmanager, suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from agentmesh.contract.protocol import (
    FRAME_END,
    MAX_FRAME_BYTES,
    Request,
    Response,
    decode_request,
    encode_frame,
)


class SidecarLink:
    """One accepted connection, with responses controlled by the scenario."""

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.reader = reader
        self.writer = writer

    async def request(self) -> Request:
        """Read and validate one request."""
        return decode_request(await self.reader.readuntil(FRAME_END))

    async def reply(self, response: Response) -> None:
        """Send a normal protocol reply."""
        await self.raw(encode_frame(response))

    async def raw(self, data: bytes) -> None:
        """Send a raw record to exercise the receiver's framing."""
        self.writer.write(data)
        await self.writer.drain()

    @contextmanager
    def pause_reads(self) -> Iterator[asyncio.Event]:
        """Hold back socket reads and observe when the first bytes arrive."""
        loop = asyncio.get_running_loop()
        transport = self.writer.transport
        socket = self.writer.get_extra_info("socket")
        descriptor = os.dup(socket.fileno())
        readable = asyncio.Event()
        transport.pause_reading()
        try:
            loop.add_reader(descriptor, readable.set)
            yield readable
        finally:
            loop.remove_reader(descriptor)
            os.close(descriptor)
            transport.resume_reading()

    def abort(self) -> None:
        """Lose the connection while the sender may still be draining."""
        self.writer.transport.abort()

    async def close(self) -> None:
        """Disconnect the peer and release its transport."""
        self.writer.close()
        with suppress(OSError):
            await self.writer.wait_closed()


class SidecarPeer:
    """Own the listener, accepted sockets and scenarios' outstanding calls."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.accepted: asyncio.Queue[SidecarLink] = asyncio.Queue()
        self.links: list[SidecarLink] = []
        self.tasks: list[asyncio.Task[Any]] = []

    def accept(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Record a new link so the scenario can communicate through it."""
        link = SidecarLink(reader, writer)
        self.links.append(link)
        self.accepted.put_nowait(link)

    async def connection(self) -> SidecarLink:
        """Take the next accepted socket."""
        return await self.accepted.get()

    def task[T](self, work: Coroutine[Any, Any, T]) -> asyncio.Task[T]:
        """Retain a task through test teardown."""
        task = asyncio.create_task(work)
        self.tasks.append(task)
        return task

    async def cleanup(self) -> None:
        """Release unfinished calls and all accepted sockets."""
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await asyncio.gather(*(link.close() for link in self.links))


@asynccontextmanager
async def sidecar_peer() -> AsyncGenerator[SidecarPeer]:
    """Run a real Unix listener at a short path and close its accepted sockets."""
    with TemporaryDirectory(prefix="mesh-") as directory:
        peer = SidecarPeer(Path(directory) / "sidecar.sock")
        server = await asyncio.start_unix_server(
            peer.accept, peer.path, limit=MAX_FRAME_BYTES
        )
        try:
            yield peer
        finally:
            server.close()
            await peer.cleanup()
            await server.wait_closed()
