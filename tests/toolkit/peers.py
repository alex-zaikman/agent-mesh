"""Loopback peers that stand in for a server's side of a connection."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import struct
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

from tachles.broker.server import HOST
from tests.toolkit.ports import ANY_FREE_PORT


def server_info(max_payload: int) -> bytes:
    """Return an INFO line a client can answer with CONNECT and PING."""
    options = (
        '{"server_id":"peer","version":"2.15.3",'
        f'"max_payload":{max_payload},"headers":true}}'
    )
    return b"INFO " + options.encode() + b"\r\n"


# Enough of a greeting for the client to send CONNECT and PING.
SERVER_INFO = server_info(1048576)
_ERR = b"-ERR 'Authorization Violation'\r\n"
_PONG = b"PONG\r\n"


@dataclass
class RejectedHandshake:
    """A peer that accepts TCP, then rejects the handshake and stays open."""

    port: int
    closed: asyncio.Event
    command: bytearray = field(default_factory=bytearray)


@dataclass
class HeldPong:
    """A peer that answers the handshake, then holds the next PONG."""

    port: int
    ping: asyncio.Event
    release: asyncio.Event


@dataclass
class CommandBeforePing:
    """Bytes that arrived after the handshake and before the next PING."""

    port: int
    before_ping: bytes = b""


@dataclass
class StalledRead:
    """A peer that stops reading once it has seen `token`, until released.

    `received` is everything read after the release, through the client's close.
    """

    port: int
    paused: asyncio.Event
    release: asyncio.Event
    finished: asyncio.Event
    received: bytearray = field(default_factory=bytearray)


def read_until(sock: socket.socket, marker: bytes) -> bytes:
    """Read from `sock` until `marker` arrives."""
    buf = b""
    while marker not in buf:
        chunk = sock.recv(65536)
        if chunk == b"":
            raise EOFError(buf)
        buf += chunk
    return buf


async def _read_through(reader: asyncio.StreamReader, marker: bytes) -> bytes:
    buf = b""
    while marker not in buf:
        chunk = await reader.read(4096)
        if chunk == b"":
            break
        buf += chunk
    return buf


@contextlib.asynccontextmanager
async def rejecting_peer() -> AsyncIterator[RejectedHandshake]:
    """Yield a peer that sends `-ERR` after CONNECT and stays open."""
    handshake = RejectedHandshake(port=0, closed=asyncio.Event())

    async def reject(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        writer.write(SERVER_INFO)
        await writer.drain()
        handshake.command.extend(await _read_through(reader, b"PING"))
        if not handshake.command:
            handshake.closed.set()
            writer.close()
            await writer.wait_closed()
            return
        writer.write(_ERR)
        await writer.drain()
        if await reader.read(1) == b"":
            handshake.closed.set()
        writer.close()

    peer = await asyncio.start_server(reject, HOST, ANY_FREE_PORT)
    async with peer:
        handshake.port = peer.sockets[0].getsockname()[1]
        yield handshake


@contextlib.asynccontextmanager
async def held_pong_peer() -> AsyncIterator[HeldPong]:
    """Yield a peer that completes the handshake, then waits to answer one PING."""
    held = HeldPong(port=0, ping=asyncio.Event(), release=asyncio.Event())

    async def answer(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        writer.write(SERVER_INFO)
        await writer.drain()
        await _read_through(reader, b"PING")
        writer.write(_PONG)
        await writer.drain()
        await _read_through(reader, b"PING")
        held.ping.set()
        await held.release.wait()
        writer.write(_PONG)
        await writer.drain()

    peer = await asyncio.start_server(answer, HOST, ANY_FREE_PORT)
    async with peer:
        held.port = peer.sockets[0].getsockname()[1]
        yield held


@contextlib.asynccontextmanager
async def command_before_ping_peer() -> AsyncIterator[CommandBeforePing]:
    """Yield a peer that answers two pings and records the bytes before the second."""
    recorded = CommandBeforePing(port=0)

    async def answer(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        writer.write(SERVER_INFO)
        await writer.drain()
        buf = b""
        pings = 0
        while pings < 2:
            chunk = await reader.read(4096)
            if chunk == b"":
                break
            buf += chunk
            while b"PING\r\n" in buf and pings < 2:
                before, buf = buf.split(b"PING\r\n", 1)
                pings += 1
                if pings == 2:
                    recorded.before_ping = before
                writer.write(_PONG)
                await writer.drain()
        while await reader.read(4096):
            pass
        writer.close()

    peer = await asyncio.start_server(answer, HOST, ANY_FREE_PORT)
    async with peer:
        recorded.port = peer.sockets[0].getsockname()[1]
        yield recorded


@contextlib.asynccontextmanager
async def stalled_read_peer(token: bytes) -> AsyncIterator[StalledRead]:
    """Yield a peer that reads through `token`, then nothing until released.

    The receive window is small, so a publish larger than that window stays
    in the client's write until this peer reads again.
    """
    stalled = StalledRead(
        port=0,
        paused=asyncio.Event(),
        release=asyncio.Event(),
        finished=asyncio.Event(),
    )

    async def answer(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        sock = writer.get_extra_info("socket")
        assert sock is not None, "the peer connection has no socket"
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        writer.write(SERVER_INFO)
        await writer.drain()
        buf = b""
        while b"PING\r\n" not in buf:
            chunk = await reader.read(4096)
            if chunk == b"":
                stalled.finished.set()
                return
            buf += chunk
        writer.write(_PONG)
        await writer.drain()
        while token not in buf:
            chunk = await reader.read(4096)
            if chunk == b"":
                stalled.finished.set()
                return
            buf += chunk
        stalled.paused.set()
        await stalled.release.wait()
        while True:
            chunk = await reader.read(65536)
            if chunk == b"":
                break
            stalled.received.extend(chunk)
        stalled.finished.set()
        writer.close()

    peer = await asyncio.start_server(answer, HOST, ANY_FREE_PORT)
    async with peer:
        stalled.port = peer.sockets[0].getsockname()[1]
        yield stalled


@contextlib.asynccontextmanager
async def accepted_peer(max_payload: int) -> AsyncIterator[int]:
    """Yield the port of a peer that completes the handshake and stays open."""

    async def accept(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        writer.write(server_info(max_payload))
        await writer.drain()
        await _read_through(reader, b"PING")
        writer.write(_PONG)
        await writer.drain()
        await reader.read()
        writer.close()

    peer = await asyncio.start_server(accept, HOST, ANY_FREE_PORT)
    async with peer:
        yield peer.sockets[0].getsockname()[1]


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


@dataclass
class SidecarBroker:
    """Control a broker peer after its handshake and subscription flush."""

    port: int
    ready: asyncio.Event
    published: asyncio.Future[bytes]
    drop: asyncio.Event
    closed: asyncio.Event


@contextlib.asynccontextmanager
async def sidecar_broker(
    *, stop_at_publish: bool = False, hold_subscriptions: bool = False
) -> AsyncIterator[SidecarBroker]:
    """Let tests stall the subscription or publish round trip."""
    broker = SidecarBroker(
        port=0,
        ready=asyncio.Event(),
        published=asyncio.get_running_loop().create_future(),
        drop=asyncio.Event(),
        closed=asyncio.Event(),
    )

    async def answer(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            sock = writer.get_extra_info("socket")
            if stop_at_publish:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            writer.write(SERVER_INFO)
            assert (await reader.readline()).startswith(b"CONNECT ")
            assert await reader.readline() == b"PING\r\n"
            writer.write(_PONG)
            command = await reader.readline()
            while command.startswith(b"SUB "):
                command = await reader.readline()
            assert command == b"PING\r\n"
            if hold_subscriptions:
                broker.ready.set()
                assert await reader.read() == b""
                return
            writer.write(_PONG)
            await writer.drain()
            broker.ready.set()

            command = await reader.readline()
            if command.startswith(b"PUB "):
                size = int(command.split()[-1])
                if stop_at_publish:
                    writer.transport.pause_reading()
                    broker.published.set_result(command)
                else:
                    broker.published.set_result(await reader.readexactly(size))
                    assert await reader.readexactly(2) == b"\r\n"
                    assert await reader.readline() == b"PING\r\n"
                await broker.drop.wait()
                if stop_at_publish:
                    sock.setsockopt(
                        socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
                    )
        finally:
            writer.transport.abort()
            with contextlib.suppress(OSError):
                await writer.wait_closed()
            broker.closed.set()

    peer = await asyncio.start_server(answer, HOST, ANY_FREE_PORT)
    async with peer:
        broker.port = peer.sockets[0].getsockname()[1]
        try:
            yield broker
        finally:
            broker.drop.set()
            if broker.ready.is_set():
                await broker.closed.wait()
