"""A request returns its reply, times out on silence, or reports nobody listening."""

from __future__ import annotations

import asyncio
from unittest.mock import ANY

import pytest

from agentmesh.bus.client import Message
from agentmesh.bus.errors import NoResponders, PayloadTooLarge, Timeout
from tests.toolkit.clients import OpenConnection, queued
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

    async def test_payload_larger_than_max_payload_is_rejected_and_not_sent(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as requester, connections() as responder:
            incoming = await responder.subscribe("work")
            await responder.flush()
            oversized = b"x" * (requester.max_payload + 1)
            with pytest.raises(PayloadTooLarge):
                await requester.request("work", oversized, timeout=0)
            await connections.caught_up(requester, responder)

            assert await queued(incoming) == ()

    async def test_request_with_no_subscriber_raises_no_responders(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as requester:
            with pytest.raises(NoResponders):
                await requester.request("work", b"ask", timeout=HUNG_TEST_GUARD)
