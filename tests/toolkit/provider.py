"""Replay pinned Linux arm64 harness exchanges with synthetic credentials."""

from __future__ import annotations

import asyncio
import gzip
import socket
import struct
from base64 import b64encode
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass, field
from functools import partial

from websockets.extensions.permessage_deflate import PerMessageDeflate
from websockets.frames import OP_CONT, OP_PING, OP_TEXT, Frame

from tachles.credentials.observations import Observations
from tachles.credentials.proxy import ProviderProxy, loopback_upstream
from tests.toolkit.processes import HUNG_TEST_GUARD

# Captured at 6dad1b8 before substitution. Codex 0.179.0 used a WebSocket
# live and fell back to HTTP after a controlled 426. Claude Code 2.1.349
# used the literal query and received a chunked response.
PLACEHOLDER = "turn-placeholder"
OPENAI = "api.openai.com"
ANTHROPIC = "api.anthropic.com"
OPENAI_KEY = "openai-real-key"
ANTHROPIC_KEY = "anthropic-real-key"
HTTP = "POST /v1/responses HTTP/1.1"
MESSAGES = "POST /v1/messages?beta=true HTTP/1.1"
WS = "GET /v1/responses HTTP/1.1"
# RFC 6455 example handshake.
WS_NONCE = b64encode(b"the sample nonce").decode()
UPGRADE = (
    "Connection: keep-alive, Upgrade",
    "Upgrade: WebSocket",
    "Sec-WebSocket-Version: 13",
    f"Sec-WebSocket-Key: {WS_NONCE}",
)
BODY = b'{"input":"hello"}'
STREAM = (
    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
    b'6\r\n{"ok":\r\n5\r\ntrue}\r\n0\r\n\r\n'
)
SWITCH = (
    b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
    b"Connection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n"
)
CLIENT_FRAME = b"\x81\x82\x01\x02\x03\x04ik"
SERVER_FRAME = b"\x81\x02ok"
DENIED = b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"


def ok_response(body: bytes) -> bytes:
    return f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body


OK = ok_response(b'{"ok":true}')


def request(
    line: str = HTTP,
    *,
    host: str = OPENAI,
    token: str | None = PLACEHOLDER,
    fields: tuple[str, ...] = (),
    body: bytes = BODY,
) -> bytes:
    headers = [line, f"Host: {host}"]
    if token is not None:
        auth = "x-api-key:" if host == ANTHROPIC else "Authorization: Bearer"
        headers.append(f"{auth} {token}")
    if body:
        headers.append(f"Content-Length: {len(body)}")
    headers.extend(fields)
    return ("\r\n".join(headers) + "\r\n\r\n").encode() + body


@asynccontextmanager
async def guest(
    port: int, data: bytes
) -> AsyncIterator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(data)
        await writer.drain()
        yield reader, writer
    finally:
        writer.close()
        await writer.wait_closed()


async def exchange(port: int, data: bytes) -> bytes:
    async with guest(port, data) as (reader, _):
        return await reader.read()


async def reset_client(port: int) -> None:
    async with guest(port, request()) as (_, writer):
        sock = writer.get_extra_info("socket")
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        writer.transport.abort()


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
    response: bytes | None
    responses: list[bytes | OpenStream] = field(default_factory=list)
    listener: asyncio.Server | None = None
    accepts: list[str] = field(default_factory=list)
    requests: list[tuple[str, dict[str, str], bytes]] = field(default_factory=list)
    received: asyncio.Event = field(default_factory=asyncio.Event)
    trailing: asyncio.Queue[bytes] = field(default_factory=asyncio.Queue)

    async def serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            header = await reader.readuntil(b"\r\n\r\n")
            line, *fields = header[:-4].decode().split("\r\n")
            headers = {}
            for item in fields:
                name, value = item.split(":", 1)
                headers[name.lower()] = value.strip()
            body = await reader.readexactly(int(headers.get("content-length", "0")))
            self.requests.append((line, headers, body))
            self.received.set()
            if self.responses:
                response = self.responses.pop(0)
                writer.write(
                    response.prefix if isinstance(response, OpenStream) else response
                )
                await writer.drain()
                if isinstance(response, OpenStream):
                    await reader.read()
                return
            if self.response is not None:
                writer.write(self.response)
                await writer.drain()
            if self.response == SWITCH:
                frame = await reader.readexactly(len(CLIENT_FRAME))
                self.trailing.put_nowait(frame)
                writer.write(SERVER_FRAME)
                await writer.drain()
            else:
                self.trailing.put_nowait(await reader.read())
        except asyncio.IncompleteReadError, ConnectionError:
            return
        finally:
            writer.close()
            await writer.wait_closed()


@asynccontextmanager
async def provider_peer(
    response: bytes | None = OK,
    *,
    anthropic_key: str | None = ANTHROPIC_KEY,
    observations: Observations | None = None,
) -> AsyncIterator[tuple[ProviderPeer, ProviderProxy, int]]:
    peer = ProviderPeer(response)
    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        asyncio.TaskGroup() as tasks,
        AsyncExitStack() as servers,
    ):

        def accept(
            host: str, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            peer.accepts.append(host)
            tasks.create_task(peer.serve(reader, writer))

        upstreams = {}
        for host in (OPENAI, ANTHROPIC):
            server = await servers.enter_async_context(
                await asyncio.start_server(partial(accept, host), "127.0.0.1", 0)
            )
            upstreams[host] = loopback_upstream(
                f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            )
        keys = {"OPENAI_API_KEY": OPENAI_KEY}
        if anthropic_key is not None:
            keys["ANTHROPIC_API_KEY"] = anthropic_key
        proxy = ProviderProxy(keys, upstreams, observations=observations)
        port = await proxy.listen_tcp("127.0.0.1", 0)
        proxy.bind(PLACEHOLDER)
        try:
            yield peer, proxy, port
        finally:
            await proxy.close()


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
    evidence = Observations()
    async with provider_peer(observations=evidence) as (peer, _, port):
        peer.responses.extend(responses)

        async def send(*, upgrade=False):
            if upgrade:
                fields = (*UPGRADE, "Sec-WebSocket-Extensions: permessage-deflate")
                data = request(WS, host=host, fields=fields, body=b"")
            else:
                data = request(HTTP if host == OPENAI else MESSAGES, host=host)
            async with guest(port, data) as (reader, writer):
                writer.write_eof()
                return await reader.read()

        yield evidence, send
        assert not peer.responses
