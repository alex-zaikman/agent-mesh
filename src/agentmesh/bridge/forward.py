"""Forward guest localhost provider traffic to the trusted vsock proxy."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import Awaitable, Callable

from agentmesh.contract.relay import (
    ANTHROPIC_HOST,
    ANTHROPIC_LOOPBACK_PORT,
    CHUNK_SIZE,
    OPENAI_HOST,
    OPENAI_LOOPBACK_PORT,
    PROVIDER_VSOCK_PORT,
)

type Accept = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]

HOSTS = {
    OPENAI_LOOPBACK_PORT: OPENAI_HOST,
    ANTHROPIC_LOOPBACK_PORT: ANTHROPIC_HOST,
}


async def serve() -> None:
    servers = [
        await asyncio.start_server(_handler(port), host="127.0.0.1", port=port)
        for port in HOSTS
    ]
    async with asyncio.TaskGroup() as group:
        for server in servers:
            group.create_task(server.serve_forever())


def _handler(port: int) -> Accept:
    host = HOSTS[port]

    async def accept(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            header = await reader.readuntil(b"\r\n\r\n")
            rewritten = _rewrite_host(header, host)
            link = socket.socket(socket.AF_VSOCK, socket.SOCK_STREAM)  # pyrefly: ignore[missing-attribute]
            link.connect((socket.VMADDR_CID_HOST, PROVIDER_VSOCK_PORT))  # pyrefly: ignore[missing-attribute]
            remote_reader, remote_writer = await asyncio.open_connection(sock=link)
            remote_writer.write(rewritten)
            await remote_writer.drain()
            await _pump(reader, writer, remote_reader, remote_writer)
        except OSError, asyncio.IncompleteReadError:
            writer.close()
            await writer.wait_closed()

    return accept


def _rewrite_host(header: bytes, host: str) -> bytes:
    lines = header.decode("iso-8859-1").split("\r\n")
    rewritten = [lines[0]]
    seen = False
    for line in lines[1:]:
        if line.lower().startswith("host:"):
            rewritten.append(f"Host: {host}")
            seen = True
        else:
            rewritten.append(line)
    if not seen:
        rewritten.insert(1, f"Host: {host}")
    return "\r\n".join(rewritten).encode("iso-8859-1")


async def _pump(
    left_reader: asyncio.StreamReader,
    left_writer: asyncio.StreamWriter,
    right_reader: asyncio.StreamReader,
    right_writer: asyncio.StreamWriter,
) -> None:
    async def copy(source: asyncio.StreamReader, dest: asyncio.StreamWriter) -> None:
        while data := await source.read(CHUNK_SIZE):
            dest.write(data)
            await dest.drain()
        dest.close()
        await dest.wait_closed()

    try:
        await asyncio.gather(
            copy(left_reader, right_writer),
            copy(right_reader, left_writer),
        )
    finally:
        left_writer.close()
        await left_writer.wait_closed()
