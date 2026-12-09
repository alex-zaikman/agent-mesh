"""A greeting that is not a NATS server's is refused."""

from __future__ import annotations

import asyncio

import pytest
from pydantic import ValidationError

from agentmesh.broker.server import server_info
from tests.toolkit.peers import greeting_peer
from tests.toolkit.processes import HUNG_TEST_GUARD


class TestServerInfo:
    @pytest.mark.parametrize(
        ("greeting", "refusal"),
        [
            pytest.param(b"", OSError, id="closed-before-greeting"),
            pytest.param(
                b'{"version": "2.15.3"}\r\n', ValueError, id="not-an-info-line"
            ),
            pytest.param(b"INFO {}\r\n", ValidationError, id="info-without-version"),
            pytest.param(b"INFO not-json\r\n", ValidationError, id="info-not-json"),
        ],
    )
    async def test_unexpected_greeting_is_refused(
        self, greeting: bytes, refusal: type[Exception]
    ) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD), greeting_peer(greeting) as port:
            with pytest.raises(refusal):
                await server_info(port)
