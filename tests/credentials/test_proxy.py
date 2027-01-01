"""The trusted proxy lends provider credentials only for recorded operations."""

from __future__ import annotations

import asyncio

import pytest

from tachles.credentials.proxy import BODY_LIMIT
from tests.toolkit.provider import (
    ANTHROPIC,
    ANTHROPIC_KEY,
    BODY,
    CLIENT_FRAME,
    DENIED,
    HTTP,
    MESSAGES,
    OK,
    OPENAI,
    OPENAI_KEY,
    SERVER_FRAME,
    STREAM,
    SWITCH,
    UPGRADE,
    WS,
    WS_NONCE,
    exchange,
    guest,
    ok_response,
    provider_peer,
    request,
    reset_client,
)


class TestProviderProxy:
    @pytest.mark.parametrize(
        "data",
        [
            pytest.param(request("POST /v1/files HTTP/1.1"), id="files"),
            request(MESSAGES),
            request(host=ANTHROPIC),
            request("POST /v1/messages HTTP/1.1", host=ANTHROPIC),
            request("DELETE /v1/responses HTTP/1.1"),
            request("post /v1/responses HTTP/1.1"),
            request("POST /v1/responses HTTP/1.0"),
            request("POST /v1/responses/extra HTTP/1.1"),
            request("POST /v1/%72esponses HTTP/1.1"),
            request("POST https://api.openai.com/v1/responses HTTP/1.1"),
            request("POST /v1/responses?extra=1 HTTP/1.1"),
            request(WS, body=b""),
            request(WS, fields=UPGRADE),
            request(
                WS,
                fields=("Connection: Upgrade, Upgrade", "Upgrade: websocket"),
                body=b"",
            ),
            request(fields=("Connection: keep alive",)),
            request(WS, fields=("Upgrade: websocket",), body=b""),
            request(WS, fields=("Connection: Upgrade",), body=b""),
            request(
                WS, fields=("Connection: xupgrade", "Upgrade: websocket"), body=b""
            ),
            request(WS, fields=(*UPGRADE, "Upgrade: websocket"), body=b""),
            request(WS, fields=(*UPGRADE, "Connection: Upgrade"), body=b""),
            request(fields=UPGRADE),
            request(fields=UPGRADE, body=b""),
            request(fields=("Connection: Upgrade", "Upgrade: h2c")),
            request(fields=("Upgrade: websocket",)),
            request(fields=("Connection: Upgrade",)),
            request(fields=(f"Host: {OPENAI}",)),
            request(host=f"{OPENAI}:443"),
            request(fields=("Invalid field: value",)),
            request(fields=("Malformed",)),
            request(fields=("X-Test: one\ntwo",)),
            request(fields=("Content-Length: 0",)),
            request(fields=("Content-Length: +0",), body=b""),
            request(fields=("Transfer-Encoding: chunked",)),
            request(fields=("Transfer-Encoding: chunked",), body=b""),
            request("POST /v1/files HTTP/1.1", fields=("Content-Length: 1",), body=b""),
            request(token=None),
            request(token="wrong-placeholder"),
            request(host="example.invalid"),
        ],
    )
    async def test_denies_before_connect_and_allows_followup(self, data: bytes) -> None:
        async with provider_peer() as (peer, _, port):
            response = await exchange(port, data)
            assert (response, peer.accepts) == (DENIED, [])
            assert await exchange(port, request()) == OK
            assert peer.accepts == [OPENAI]

    async def test_denies_unrecorded_route_before_key_lookup(self) -> None:
        async with provider_peer(anthropic_key=None) as (peer, _, port):
            assert await exchange(port, request(host=ANTHROPIC)) == DENIED
            assert peer.accepts == []
            assert await exchange(port, request()) == OK
            assert peer.accepts == [OPENAI]

    @pytest.mark.parametrize(
        ("line", "host", "auth", "response", "body_size"),
        [
            (HTTP, OPENAI, {"authorization": f"Bearer {OPENAI_KEY}"}, OK, len(BODY)),
            (MESSAGES, ANTHROPIC, {"x-api-key": ANTHROPIC_KEY}, STREAM, len(BODY)),
            pytest.param(
                HTTP,
                OPENAI,
                {"authorization": f"Bearer {OPENAI_KEY}"},
                OK,
                BODY_LIMIT,
                id="at-body-limit",
            ),
        ],
    )
    async def test_forwards_recorded_http_with_provider_key(
        self,
        line: str,
        host: str,
        auth: dict[str, str],
        response: bytes,
        body_size: int,
    ) -> None:
        body = BODY.ljust(body_size)
        async with provider_peer(response) as (peer, _, port):
            assert await exchange(port, request(line, host=host, body=body)) == response
            assert peer.accepts == [host]
            assert peer.requests == [
                (line, {"host": host, "content-length": str(body_size), **auth}, body)
            ]

    async def test_preserves_repeated_http_response_fields(self) -> None:
        response = OK.replace(b"\r\n", b"\r\nSet-Cookie: a=1\r\nSet-Cookie: b=2\r\n", 1)
        async with provider_peer(response) as (_, _, port):
            assert await exchange(port, request()) == response

    async def test_tunnels_only_after_a_websocket_switch(self) -> None:
        async with provider_peer(SWITCH) as (peer, _, port):
            async with guest(port, request(WS, fields=UPGRADE, body=b"")) as (
                reader,
                writer,
            ):
                assert await reader.readuntil(b"\r\n\r\n") == SWITCH
                writer.write(CLIENT_FRAME)
                await writer.drain()
                assert await reader.readexactly(len(SERVER_FRAME)) == SERVER_FRAME
                assert await peer.trailing.get() == CLIENT_FRAME
            assert peer.requests == [
                (
                    WS,
                    {
                        "host": OPENAI,
                        "authorization": f"Bearer {OPENAI_KEY}",
                        "connection": "keep-alive, Upgrade",
                        "upgrade": "WebSocket",
                        "sec-websocket-version": "13",
                        "sec-websocket-key": WS_NONCE,
                    },
                    b"",
                )
            ]

    @pytest.mark.parametrize(
        "response",
        [
            b"HTTP/1.1 426 Upgrade Required\r\nUpgrade: websocket\r\nContent-Length: 2\r\n\r\nno",
            b"HTTP/1.1 426 Upgrade Required\r\nUpgrade: websocket\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nno\r\n0\r\n\r\n",
        ],
    )
    async def test_refused_upgrade_closes_before_fresh_http_fallback(
        self, response: bytes
    ) -> None:
        async with provider_peer(response) as (peer, _, port):
            queued = request(WS, fields=UPGRADE, body=b"") + request()
            assert await exchange(port, queued) == response
            assert await peer.trailing.get() == b""
            peer.response = OK
            assert await exchange(port, request()) == OK
            assert peer.accepts == [OPENAI, OPENAI]

    @pytest.mark.parametrize(
        ("data", "response"),
        [
            (
                request(WS, fields=UPGRADE, body=b""),
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n",
            ),
            (
                request(WS, fields=UPGRADE, body=b""),
                b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n",
            ),
            (
                request(WS, fields=UPGRADE, body=b""),
                b"HTTP/1.1 101 Switching Protocols\r\n\r\n",
            ),
            (
                request(WS, fields=UPGRADE, body=b""),
                SWITCH.replace(b"\r\n", b"\r\nUpgrade: h2c\r\n", 1),
            ),
            (
                request(WS, fields=UPGRADE, body=b""),
                SWITCH.replace(b"HTTP/1.1", b"HTTP/1.0"),
            ),
            (
                request(),
                b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
            ),
        ],
    )
    async def test_invalid_switch_closes_without_a_tunnel(
        self, data: bytes, response: bytes
    ) -> None:
        async with provider_peer(response) as (peer, _, port):
            assert await exchange(port, data + request()) == b""
            assert await peer.trailing.get() == b""

    async def test_refuses_a_replay_after_the_turn_unbinds(self) -> None:
        async with provider_peer() as (peer, proxy, port):
            proxy.unbind()
            assert await exchange(port, request(MESSAGES, host=ANTHROPIC)) == DENIED
            assert peer.accepts == []

    async def test_refuses_oversized_length_before_reading_and_allows_followup(
        self,
    ) -> None:
        data = request(fields=(f"Content-Length: {BODY_LIMIT + 1}",), body=b"")
        async with provider_peer() as (peer, _, port):
            assert await exchange(port, data) == b""
            assert peer.accepts == []
            assert await exchange(port, request()) == OK
            assert peer.accepts == [OPENAI]

    async def test_oversized_header_is_refused_and_the_listener_stays_up(self) -> None:
        async with provider_peer() as (peer, _, port):
            assert (
                await exchange(port, request(fields=("X-Pad: " + "a" * 70000,))) == b""
            )
            assert await exchange(port, request(host=OPENAI.upper())) == OK
            assert peer.accepts == [OPENAI]

    async def test_client_reset_after_a_request_does_not_break_the_listener(
        self,
    ) -> None:
        loop = asyncio.get_running_loop()
        previous = loop.get_exception_handler()
        seen: list[BaseException | None] = []
        loop.set_exception_handler(
            lambda _loop, context: seen.append(context.get("exception"))
        )
        try:
            async with provider_peer() as (_, _, port):
                await reset_client(port)
                assert await exchange(port, request()) == OK
        finally:
            loop.set_exception_handler(previous)
        assert not any(isinstance(error, ConnectionResetError) for error in seen)

    async def test_shutdown_releases_a_client_that_stops_reading(self) -> None:
        # Exceed both socket buffers to hold the proxy in drain.
        async with (
            provider_peer(ok_response(b"x" * (8 << 20))) as (_, proxy, port),
            guest(port, request()) as (reader, writer),
        ):
            try:
                await reader.readuntil(b"\r\n\r\n")
                assert await reader.readexactly(1) == b"x"
                await proxy.close()
                with pytest.raises(ConnectionRefusedError):
                    await asyncio.open_connection("127.0.0.1", port)
            finally:
                writer.transport.abort()

    async def test_close_returns_while_an_upstream_request_is_held(self) -> None:
        async with provider_peer(None) as (peer, proxy, port):
            async with guest(port, request()) as (reader, _):
                await peer.received.wait()
                await proxy.close()
                assert await reader.read() == b""
                assert await peer.trailing.get() == b""
            with pytest.raises((ConnectionError, OSError)):
                await asyncio.open_connection("127.0.0.1", port)
