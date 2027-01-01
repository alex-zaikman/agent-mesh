"""Local provider peer that records injected credentials."""

from __future__ import annotations

import asyncio
import gzip
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from websockets.extensions.permessage_deflate import PerMessageDeflate
from websockets.frames import OP_CONT, OP_PING, OP_TEXT, Frame

from tachles.contract.relay import CHUNK_SIZE, OPENAI_HOST
from tachles.credentials.observations import Observations
from tachles.credentials.proxy import ProviderProxy, loopback_upstream
from tests.toolkit.processes import HUNG_TEST_GUARD


@dataclass
class OpenStream:
    payload: bytes
    content_type: str = "text/event-stream"

    @property
    def prefix(self) -> bytes:
        return (
            f"HTTP/1.1 200 OK\r\nContent-Type: {self.content_type}\r\n".encode()
            + b"Transfer-Encoding: chunked\r\n\r\n"
            + f"{len(self.payload):x}\r\n".encode()
            + self.payload
            + b"\r\n"
        )


@dataclass
class ProviderPeer:
    host: str
    port: int
    chunked: bool = False
    listener: asyncio.Server | None = None
    responses: list[bytes | OpenStream] = field(default_factory=list)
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
        if peer.responses:
            response = peer.responses.pop(0)
            writer.write(
                response.prefix if isinstance(response, OpenStream) else response
            )
            await writer.drain()
            if isinstance(response, OpenStream):
                await reader.read()
            writer.close()
            await writer.wait_closed()
            return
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
    peer.listener = server
    sockets = server.sockets
    if not sockets:
        raise RuntimeError("provider peer did not bind")
    peer.port = int(sockets[0].getsockname()[1])
    try:
        yield peer
    finally:
        server.close()
        await server.wait_closed()


def http_response(
    payload: bytes,
    *,
    status: int = 200,
    content_type: str = "application/json",
    encoding: str = "identity",
) -> bytes:
    return (
        f"HTTP/1.1 {status} Test\r\nContent-Type: {content_type}\r\n"
        f"Content-Encoding: {encoding}\r\nContent-Length: {len(payload)}\r\n\r\n"
    ).encode() + payload


def compressed_frames(*events: bytes) -> bytes:
    extension = PerMessageDeflate(False, False, 15, 15)
    frames = bytearray()
    for data in events:
        for frame in (
            Frame(OP_TEXT, data[:4], False),
            Frame(OP_PING, b"ping"),
            Frame(OP_CONT, data[4:]),
        ):
            frames.extend(frame.serialize(mask=False, extensions=[extension]))
    return bytes(frames)


def chunked_events(payload: bytes) -> bytes:
    compressed = gzip.compress(payload)
    return (
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\n"
        b"Content-Encoding: gzip\r\nTransfer-Encoding: chunked\r\n\r\n"
        + b"".join(b"1\r\n" + bytes([byte]) + b"\r\n" for byte in compressed)
        + b"0\r\n\r\n"
    )


@asynccontextmanager
async def observed_proxy(host, *responses):
    async with provider_peer() as peer:
        peer.responses.extend(responses)
        evidence = Observations()
        proxy = ProviderProxy(
            {"OPENAI_API_KEY": "key", "ANTHROPIC_API_KEY": "key"},
            {host: loopback_upstream(peer.url)},
            observations=evidence,
        )
        port = await proxy.listen_tcp(peer.host, 0)
        proxy.bind("placeholder")

        async def request(*, upgrade=False):
            path = "/v1/responses" if host == OPENAI_HOST else "/v1/messages?beta=true"
            reader, writer = await asyncio.open_connection(peer.host, port)
            try:
                writer.write(
                    (
                        f"POST {path} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer placeholder\r\n"
                    ).encode()
                )
                if upgrade:
                    writer.write(
                        b"Upgrade: websocket\r\nSec-WebSocket-Extensions: permessage-deflate\r\n"
                    )
                writer.write(b"\r\n")
                writer.write_eof()
                return await reader.read()
            finally:
                writer.close()
                await writer.wait_closed()

        try:
            async with asyncio.timeout(HUNG_TEST_GUARD):
                yield evidence, request
        finally:
            await proxy.close()
        assert not peer.responses
