"""A request returns its reply, times out on silence, or reports nobody listening."""

from __future__ import annotations

import asyncio
from unittest.mock import ANY

import pytest

from agentmesh.bus.client import Message
from agentmesh.bus.errors import NoResponders, Timeout
from tests.toolkit.clients import OpenConnection
from tests.toolkit.processes import HUNG_TEST_GUARD


class TestRequest:
    async def test_request_returns_the_reply_payload(
        self, connections: OpenConnection
    ) -> None:
        answered = b"done"

        async with connections() as requester, connections() as responder:
            subscription = await responder.subscribe("work")
            await responder.flush()

            async def reply_once() -> None:
                message = await subscription.next(timeout=HUNG_TEST_GUARD)
                assert message.reply is not None
                assert message == Message(
                    subject="work", payload=b"ask", reply=message.reply
                )
                await responder.publish(message.reply, answered)

            replying = asyncio.create_task(reply_once())
            try:
                reply = await requester.request("work", b"ask", timeout=HUNG_TEST_GUARD)
            finally:
                await replying

            assert reply == Message(subject=ANY, payload=answered, reply=None)

    async def test_request_to_a_silent_subscriber_times_out(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as requester, connections() as silent:
            await silent.subscribe("work")
            await silent.flush()
            with pytest.raises(Timeout):
                await requester.request("work", b"ask", timeout=0)

    async def test_request_with_no_subscriber_raises_no_responders(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as requester:
            with pytest.raises(NoResponders):
                await requester.request("work", b"ask", timeout=HUNG_TEST_GUARD)
