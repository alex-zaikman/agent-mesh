"""Local provider peer that records injected credentials."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from tachles.contract.relay import CHUNK_SIZE


@dataclass
class ProviderPeer:
    host: str
    port: int
    chunked: bool = False
    requests: list[dict[str, str]] = field(default_factory=list)

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"


@asynccontextmanager
async def provider_peer(
    *, chunked: bool = False, payload: bytes = b'{"ok":true}'
) -> AsyncIterator[ProviderPeer]:
    peer = ProviderPeer("127.0.0.1", 0, chunked=chunked)

    async def accept(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        header = await reader.readuntil(b"\r\n\r\n")
        lines = header.decode("iso-8859-1").split("\r\n")
        headers = {}
        for line in lines[1:]:
            if not line:
                continue
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()
        length = int(headers.get("content-length", "0") or 0)
        body = await reader.readexactly(length) if length else b""
        peer.requests.append(
            {
                "request": lines[0],
                "authorization": headers.get("authorization", ""),
                "x_api_key": headers.get("x-api-key", ""),
                "host": headers.get("host", ""),
                "body": body.decode("iso-8859-1"),
            }
        )
        if headers.get("upgrade", "").lower() == "websocket":
            writer.write(
                b"HTTP/1.1 101 Switching Protocols\r\n"
                b"Upgrade: websocket\r\n"
                b"Connection: Upgrade\r\n\r\n"
            )
            await writer.drain()
            try:
                while data := await reader.read(CHUNK_SIZE):
                    writer.write(data)
                    await writer.drain()
            except ConnectionError, OSError:
                pass
            writer.close()
            await writer.wait_closed()
            return
        if peer.chunked:
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
                + f"{len(payload):x}\r\n".encode()
                + payload
                + b"\r\n0\r\n\r\n"
            )
        else:
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                + f"Content-Length: {len(payload)}\r\n\r\n".encode()
                + payload
            )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(accept, host=peer.host, port=0)
    sockets = server.sockets
    if not sockets:
        raise RuntimeError("provider peer did not bind")
    peer.port = int(sockets[0].getsockname()[1])
    try:
        yield peer
    finally:
        server.close()
        await server.wait_closed()
