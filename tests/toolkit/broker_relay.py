"""Relay connections to a real broker and allow a test to drop one link."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import replace

from tachles.broker.server import HOST, RunningServer, ServerConfig, mesh_server
from tests.toolkit.ports import ANY_FREE_PORT

RELAY_CHUNK_BYTES = 64 * 1024


class BrokerRelay:
    """Observe progress and control delivery of real broker traffic."""

    def __init__(self) -> None:
        self.broker: RunningServer
        self.hold_delivery: bytes | None = None
        self.hold_request: bytes | None = None
        self.hold_outbound: bytes | None = None
        self.held_outbound: list[bytes] = []
        self.hold_inbound: bytes | None = None
        self.held_inbound: list[bytes] = []
        self.hold_inbound_skip: int = 0
        self.hold_publish_ack = False
        self.before_request: Callable[[bytes], Awaitable[None]] | None = None
        self.drop_publish: bytes | None = None
        self.drop_outbound: bytes | None = None
        self.lose_info_after: bytes | None = None
        self._info_after_seen = False
        self.on_accept: Callable[[], None] | None = None
        self.accepted: asyncio.Queue[float] = asyncio.Queue()
        self.terminated = asyncio.Event()
        self.retries = 0
        self.progress: asyncio.Queue[None] = asyncio.Queue()
        self.held = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()
        self._lost: asyncio.Event | None = None
        self._connections: asyncio.Queue[asyncio.StreamWriter] = asyncio.Queue()
        self._held_ack: bytes | None = None
        self._client: asyncio.StreamWriter | None = None
        self._remote: asyncio.StreamWriter | None = None
        self._ack_release: asyncio.Task[None] | None = None

    def lose_next_response(self) -> asyncio.Event:
        """Arm while a single idle connection awaits a single broker response."""
        self._lost = asyncio.Event()
        return self._lost

    async def _outbound(self, data: bytes) -> bool:
        if self.before_request:
            await self.before_request(data)
        if self.hold_request and self.hold_request in data:
            self.hold_request = None
            self.held.set()
            await self.release.wait()
        if self.hold_outbound and self.hold_outbound in data:
            self.held_outbound.append(data)
            self.held.set()
            return True
        if self.drop_outbound and self.drop_outbound in data:
            self.drop_outbound = None
            return True
        if self.drop_publish and self.drop_publish in data:
            self.drop_publish = None
            self.lose_next_response()
        if self.lose_info_after and self.lose_info_after in data:
            self._info_after_seen = True
        elif self._info_after_seen and b"$JS.API.STREAM.INFO." in data:
            self._info_after_seen = False
            self.lose_info_after = None
            self.lose_next_response()
        if b"+TERM" in data:
            self.terminated.set()
        if b"-NAK" in data:
            self.retries += 1
        if b"+WPI" in data:
            self.progress.put_nowait(None)
        return False

    async def _inbound(self, data: bytes) -> bool:
        if self.hold_inbound and self.hold_inbound in data:
            if self.hold_inbound_skip:
                self.hold_inbound_skip -= 1
            else:
                self.hold_inbound = None
                self.held_inbound.append(data)
                self.held.set()
                return True
        if self.hold_delivery and self.hold_delivery in data:
            self.hold_delivery = None
            self.held.set()
            await self.release.wait()
        if (
            self.hold_publish_ack
            and b'"stream":' in data
            and b'"seq":' in data
            and b'"type":' not in data
        ):
            self.hold_publish_ack = False
            self._held_ack = data
            self.held.set()
            self._ack_release = asyncio.create_task(self._release_held_ack())
            return True
        if not self.release.is_set() and b"$JS.ACK." in data:
            self.held.set()
            await self.release.wait()
        if self._lost is None:
            return False
        self._lost.set()
        self._lost = None
        return True

    async def _release_held_ack(self) -> None:
        await self.release.wait()
        writer, data = self._client, self._held_ack
        self._held_ack = None
        if writer is None or data is None:
            return
        try:
            writer.write(data)
            await writer.drain()
        except OSError:
            return

    async def drop_next(self) -> None:
        """Disconnect the first connection the test has yet to claim."""
        writer = await self._connections.get()
        writer.transport.abort()

    async def release_held_outbound(
        self, *, drop: frozenset[int] = frozenset()
    ) -> None:
        """Forward held client frames, omitting the indexes in `drop`."""
        frames = list(self.held_outbound)
        self.held_outbound.clear()
        self.hold_outbound = None
        remote = self._remote
        if remote is None:
            return
        for index, frame in enumerate(frames):
            if index in drop:
                continue
            remote.write(frame)
            await remote.drain()

    async def release_held_inbound(self) -> None:
        """Forward held broker frames to the client."""
        frames = list(self.held_inbound)
        self.held_inbound.clear()
        self.hold_inbound = None
        self.hold_inbound_skip = 0
        client = self._client
        if client is None:
            return
        for frame in frames:
            client.write(frame)
            await client.drain()

    @asynccontextmanager
    async def open(
        self,
        config: ServerConfig,
        extra: tuple[str, ...] = (),
        *,
        managed: bool = False,
    ) -> AsyncIterator[RunningServer]:
        """Keep the real broker and relay alive for the mesh lifetime."""
        async with (
            mesh_server(config, extra, managed=managed) as broker,
            self.forward(broker.port) as port,
        ):
            self.broker = broker
            yield replace(broker, url=f"nats://{HOST}:{port}")

    @asynccontextmanager
    async def forward(self, target: int) -> AsyncIterator[int]:
        async with asyncio.TaskGroup() as sessions:

            def accept(
                reader: asyncio.StreamReader, writer: asyncio.StreamWriter
            ) -> None:
                if self.on_accept:
                    self.on_accept()
                self.accepted.put_nowait(asyncio.get_running_loop().time())
                self._connections.put_nowait(writer)
                self._client = writer
                sessions.create_task(_relay(reader, writer, target, self))

            listener = await asyncio.start_server(accept, HOST, ANY_FREE_PORT)
            port = listener.sockets[0].getsockname()[1]
            async with listener:
                try:
                    yield port
                finally:
                    self.release.set()
                    if self._ack_release is not None:
                        await self._ack_release
                        self._ack_release = None
                    listener.close()
                    listener.abort_clients()


async def _relay(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    port: int,
    relay: BrokerRelay,
) -> None:
    try:
        upstream, remote = await asyncio.open_connection(HOST, port)
        relay._remote = remote
        try:
            async with asyncio.TaskGroup() as pipes:
                pipes.create_task(_forward(reader, remote, relay._outbound))
                pipes.create_task(_forward(upstream, writer, relay._inbound))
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
    drop: Callable[[bytes], Awaitable[bool]],
) -> None:
    try:
        while data := await reader.read(RELAY_CHUNK_BYTES):
            if await drop(data):
                continue
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()
