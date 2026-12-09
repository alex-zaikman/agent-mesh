"""Loopback peers that stand in for a server's side of a connection."""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

from agentmesh.broker.server import HOST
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
