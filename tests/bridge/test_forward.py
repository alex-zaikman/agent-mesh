"""The guest forwarder rewrites a loopback Host to the provider name."""

from __future__ import annotations

import pytest

from agentmesh.bridge.forward import _rewrite_host
from agentmesh.contract.relay import ANTHROPIC_HOST, OPENAI_HOST


class TestGuestForwarder:
    @pytest.mark.parametrize(
        ("header", "host", "expected"),
        [
            (
                b"GET /v1/responses HTTP/1.1\r\nHost: 127.0.0.1:8080\r\n\r\n",
                OPENAI_HOST,
                b"GET /v1/responses HTTP/1.1\r\nHost: api.openai.com\r\n\r\n",
            ),
            (
                b"POST /v1/messages HTTP/1.1\r\nHost: localhost:8081\r\n\r\n",
                ANTHROPIC_HOST,
                b"POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\n\r\n",
            ),
            (
                b"GET /v1/responses HTTP/1.1\r\nUpgrade: websocket\r\n\r\n",
                OPENAI_HOST,
                b"GET /v1/responses HTTP/1.1\r\nHost: api.openai.com\r\nUpgrade: websocket\r\n\r\n",
            ),
        ],
    )
    def test_loopback_or_missing_host_becomes_the_provider_host(
        self, header: bytes, host: str, expected: bytes
    ) -> None:
        assert _rewrite_host(header, host) == expected
