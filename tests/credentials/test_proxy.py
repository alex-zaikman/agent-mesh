"""The provider proxy injects a key only for a live placeholder and allowed host."""

from __future__ import annotations

import asyncio
import socket
import struct

import pytest

from tachles.contract.relay import ANTHROPIC_HOST, OPENAI_HOST
from tachles.credentials.proxy import ProviderProxy, Upstream, loopback_upstream
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.provider import provider_peer

PLACEHOLDER = "turn-placeholder"
OPENAI_KEY = "openai-real-key"
ANTHROPIC_KEY = "anthropic-real-key"
REQUEST_BODY = '{"input":"hello"}'


async def _request(
    port: int,
    host: str,
    token: str | None,
    *,
    api_key: bool = False,
    body: str = "",
) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    headers = [
        "POST /v1/messages HTTP/1.1",
        f"Host: {host}",
        f"Content-Length: {len(body.encode())}",
    ]
    if token is not None and api_key:
        headers.append(f"x-api-key: {token}")
    elif token is not None:
        headers.append(f"Authorization: Bearer {token}")
    writer.write(("\r\n".join(headers) + "\r\n\r\n" + body).encode())
    await writer.drain()
    response = await reader.read()
    writer.close()
    await writer.wait_closed()
    return response


def _openai_record(**fields: str) -> dict[str, str]:
    record = {
        "request": "POST /v1/messages HTTP/1.1",
        "authorization": f"Bearer {OPENAI_KEY}",
        "x_api_key": "",
        "host": OPENAI_HOST,
        "body": "",
    }
    record.update(fields)
    return record


class TestProviderProxy:
    async def test_shutdown_releases_a_client_that_stops_reading(self) -> None:
        # Exceed both socket buffers to hold the proxy in drain.
        async with provider_peer(payload=b"x" * (8 << 20)) as peer:
            proxy = ProviderProxy(
                {"OPENAI_API_KEY": OPENAI_KEY},
                {OPENAI_HOST: loopback_upstream(peer.url)},
            )
            port = await proxy.listen_tcp("127.0.0.1", 0)
            proxy.bind(PLACEHOLDER)
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            try:
                writer.write(
                    f"GET / HTTP/1.1\r\nHost: {OPENAI_HOST}\r\nAuthorization: Bearer {PLACEHOLDER}\r\n\r\n".encode()
                )
                await writer.drain()
                async with asyncio.timeout(HUNG_TEST_GUARD):
                    await reader.readuntil(b"\r\n\r\n")
                    assert await reader.readexactly(1) == b"x"
                    await proxy.close()
                    with pytest.raises(ConnectionRefusedError):
                        await asyncio.open_connection("127.0.0.1", port)
            finally:
                writer.transport.abort()
                await proxy.close()

    async def test_injects_the_real_key_for_a_live_placeholder(self) -> None:
        async with provider_peer() as peer:
            proxy = ProviderProxy(
                {"OPENAI_API_KEY": OPENAI_KEY, "ANTHROPIC_API_KEY": ANTHROPIC_KEY},
                {
                    OPENAI_HOST: loopback_upstream(peer.url),
                    ANTHROPIC_HOST: loopback_upstream(peer.url),
                },
            )
            port = await proxy.listen_tcp("127.0.0.1", 0)
            proxy.bind(PLACEHOLDER)
            try:
                response = await _request(
                    port, OPENAI_HOST, PLACEHOLDER, body=REQUEST_BODY
                )
            finally:
                await proxy.close()
        assert response.startswith(b"HTTP/1.1 200")
        assert peer.requests == [_openai_record(body=REQUEST_BODY)]

    async def test_injects_the_anthropic_key_for_a_live_placeholder(self) -> None:
        async with provider_peer() as peer:
            proxy = ProviderProxy(
                {"ANTHROPIC_API_KEY": ANTHROPIC_KEY},
                {ANTHROPIC_HOST: loopback_upstream(peer.url)},
            )
            port = await proxy.listen_tcp("127.0.0.1", 0)
            proxy.bind(PLACEHOLDER)
            try:
                response = await _request(
                    port, ANTHROPIC_HOST, PLACEHOLDER, api_key=True, body=REQUEST_BODY
                )
            finally:
                await proxy.close()
        assert response.startswith(b"HTTP/1.1 200")
        assert peer.requests == [
            {
                "request": "POST /v1/messages HTTP/1.1",
                "authorization": "",
                "x_api_key": ANTHROPIC_KEY,
                "host": ANTHROPIC_HOST,
                "body": REQUEST_BODY,
            }
        ]

    async def test_tunnels_a_websocket_upgrade_with_the_injected_key(self) -> None:
        async with provider_peer() as peer:
            proxy = ProviderProxy(
                {"OPENAI_API_KEY": OPENAI_KEY},
                {OPENAI_HOST: loopback_upstream(peer.url)},
            )
            port = await proxy.listen_tcp("127.0.0.1", 0)
            proxy.bind(PLACEHOLDER)
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                (
                    "GET /v1/responses HTTP/1.1\r\n"
                    f"Host: {OPENAI_HOST}\r\n"
                    f"Authorization: Bearer {PLACEHOLDER}\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n\r\n"
                ).encode()
            )
            await writer.drain()
            header = await reader.readuntil(b"\r\n\r\n")
            writer.write(b"frame")
            await writer.drain()
            echoed = await reader.readexactly(5)
            writer.close()
            await writer.wait_closed()
            await proxy.close()
        assert header.startswith(b"HTTP/1.1 101")
        assert echoed == b"frame"
        assert peer.requests == [_openai_record(request="GET /v1/responses HTTP/1.1")]

    async def test_copies_a_chunked_provider_response(self) -> None:
        async with provider_peer(chunked=True) as peer:
            proxy = ProviderProxy(
                {"OPENAI_API_KEY": OPENAI_KEY},
                {OPENAI_HOST: loopback_upstream(peer.url)},
            )
            port = await proxy.listen_tcp("127.0.0.1", 0)
            proxy.bind(PLACEHOLDER)
            try:
                response = await _request(port, OPENAI_HOST, PLACEHOLDER)
            finally:
                await proxy.close()
        assert b"Transfer-Encoding: chunked" in response
        assert b'{"ok":true}' in response
        assert peer.requests == [_openai_record()]

    @pytest.mark.parametrize(
        ("host", "token"),
        [
            (OPENAI_HOST, None),
            (OPENAI_HOST, "wrong-placeholder"),
            ("example.invalid", PLACEHOLDER),
        ],
    )
    async def test_refuses_missing_wrong_or_foreign_requests(
        self, host: str, token: str | None
    ) -> None:
        async with provider_peer() as peer:
            proxy = ProviderProxy(
                {"OPENAI_API_KEY": OPENAI_KEY},
                {OPENAI_HOST: loopback_upstream(peer.url)},
            )
            port = await proxy.listen_tcp("127.0.0.1", 0)
            proxy.bind(PLACEHOLDER)
            try:
                response = await _request(port, host, token)
            finally:
                await proxy.close()
        assert response.startswith(b"HTTP/1.1 403")
        assert peer.requests == []

    async def test_refuses_a_replay_after_the_turn_unbinds(self) -> None:
        async with provider_peer() as peer:
            proxy = ProviderProxy(
                {"ANTHROPIC_API_KEY": ANTHROPIC_KEY},
                {ANTHROPIC_HOST: loopback_upstream(peer.url)},
            )
            port = await proxy.listen_tcp("127.0.0.1", 0)
            proxy.bind(PLACEHOLDER)
            proxy.unbind()
            try:
                response = await _request(
                    port, ANTHROPIC_HOST, PLACEHOLDER, api_key=True
                )
            finally:
                await proxy.close()
        assert response.startswith(b"HTTP/1.1 403")
        assert peer.requests == []

    async def test_oversized_header_is_refused_and_the_listener_stays_up(self) -> None:
        async with provider_peer() as peer:
            proxy = ProviderProxy(
                {"OPENAI_API_KEY": OPENAI_KEY},
                {OPENAI_HOST: loopback_upstream(peer.url)},
            )
            port = await proxy.listen_tcp("127.0.0.1", 0)
            proxy.bind(PLACEHOLDER)
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                b"POST / HTTP/1.1\r\nHost: api.openai.com\r\nX-Pad: " + b"a" * 70000
            )
            await writer.drain()
            refused = await reader.read()
            writer.close()
            await writer.wait_closed()
            try:
                response = await _request(port, OPENAI_HOST, PLACEHOLDER)
            finally:
                await proxy.close()
        assert refused == b""
        assert response.startswith(b"HTTP/1.1 200")
        assert peer.requests == [_openai_record()]

    async def test_client_reset_after_a_request_does_not_break_the_listener(
        self,
    ) -> None:
        loop = asyncio.get_running_loop()
        seen: list[BaseException | None] = []
        loop.set_exception_handler(
            lambda _loop, context: seen.append(context.get("exception"))
        )
        async with provider_peer() as peer:
            proxy = ProviderProxy(
                {"OPENAI_API_KEY": OPENAI_KEY},
                {OPENAI_HOST: loopback_upstream(peer.url)},
            )
            port = await proxy.listen_tcp("127.0.0.1", 0)
            proxy.bind(PLACEHOLDER)
            _reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                (
                    "POST /v1/messages HTTP/1.1\r\n"
                    f"Host: {OPENAI_HOST}\r\n"
                    f"Authorization: Bearer {PLACEHOLDER}\r\n"
                    "Content-Length: 0\r\n\r\n"
                ).encode()
            )
            await writer.drain()
            sock = writer.get_extra_info("socket")
            sock.setsockopt(
                socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
            )
            writer.transport.abort()
            try:
                response = await _request(port, OPENAI_HOST, PLACEHOLDER)
            finally:
                await proxy.close()
        loop.set_exception_handler(None)
        assert not any(isinstance(error, ConnectionResetError) for error in seen)
        assert response.startswith(b"HTTP/1.1 200")

    async def test_close_returns_while_an_upstream_request_is_held(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()

        async def hold(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter
        ) -> None:
            await reader.readuntil(b"\r\n\r\n")
            started.set()
            await release.wait()
            writer.close()
            await writer.wait_closed()

        upstream = await asyncio.start_server(hold, "127.0.0.1", 0)
        sockets = upstream.sockets
        if not sockets:
            raise RuntimeError("holding peer did not bind")
        port = int(sockets[0].getsockname()[1])
        proxy = ProviderProxy(
            {"OPENAI_API_KEY": OPENAI_KEY},
            {OPENAI_HOST: Upstream("127.0.0.1", port, False)},
        )
        listen = await proxy.listen_tcp("127.0.0.1", 0)
        proxy.bind(PLACEHOLDER)
        _reader, writer = await asyncio.open_connection("127.0.0.1", listen)
        writer.write(
            (
                "POST /v1/messages HTTP/1.1\r\n"
                f"Host: {OPENAI_HOST}\r\n"
                f"Authorization: Bearer {PLACEHOLDER}\r\n"
                "Content-Length: 0\r\n\r\n"
            ).encode()
        )
        await writer.drain()
        async with asyncio.timeout(HUNG_TEST_GUARD):
            await started.wait()
            await proxy.close()
        writer.close()
        await writer.wait_closed()
        release.set()
        upstream.close()
        await upstream.wait_closed()
        with pytest.raises((ConnectionError, OSError)):
            await asyncio.open_connection("127.0.0.1", listen)
