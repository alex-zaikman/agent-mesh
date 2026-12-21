"""The provider proxy injects a key only for a live placeholder and allowed host."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.contract.relay import ANTHROPIC_HOST, OPENAI_HOST
from agentmesh.credentials.proxy import ProviderProxy, loopback_upstream
from tests.toolkit.provider import provider_peer

PLACEHOLDER = "turn-placeholder"
OPENAI_KEY = "openai-real-key"
ANTHROPIC_KEY = "anthropic-real-key"


async def _request(
    port: int, host: str, token: str | None, *, api_key: bool = False
) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    headers = ["POST /v1/messages HTTP/1.1", f"Host: {host}", "Content-Length: 0"]
    if token is not None and api_key:
        headers.append(f"x-api-key: {token}")
    elif token is not None:
        headers.append(f"Authorization: Bearer {token}")
    writer.write(("\r\n".join(headers) + "\r\n\r\n").encode())
    await writer.drain()
    response = await reader.read()
    writer.close()
    await writer.wait_closed()
    return response


class TestProviderProxy:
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
                response = await _request(port, OPENAI_HOST, PLACEHOLDER)
            finally:
                await proxy.close()
        assert response.startswith(b"HTTP/1.1 200")
        assert peer.requests == [
            {
                "request": "POST /v1/messages HTTP/1.1",
                "authorization": f"Bearer {OPENAI_KEY}",
                "x_api_key": "",
                "host": OPENAI_HOST,
            }
        ]
        assert OPENAI_KEY not in PLACEHOLDER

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
