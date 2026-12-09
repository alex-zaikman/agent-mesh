"""Published bytes are queued, and an empty subject or oversized payload is rejected."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.broker.server import HOST
from agentmesh.bus.client import Message, connect
from agentmesh.bus.errors import InvalidSubject, PayloadTooLarge
from tests.toolkit.clients import OpenConnection, caught_up, queued
from tests.toolkit.peers import held_pong_peer
from tests.toolkit.processes import HUNG_TEST_GUARD


class TestPublish:
    async def test_published_bytes_are_queued_on_another_connection(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"hello", reply=None)

        async with connections() as publisher, connections() as subscriber:
            incoming = await subscriber.subscribe(sent.subject)
            await subscriber.flush()
            await publisher.publish(sent.subject, sent.payload)
            await caught_up(publisher, subscriber)

            assert await queued(incoming) == (sent,)

    async def test_reply_subject_is_delivered_with_the_payload(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"hello", reply="inbox.reply")

        async with connections() as publisher, connections() as subscriber:
            incoming = await subscriber.subscribe(sent.subject)
            await subscriber.flush()
            await publisher.publish(sent.subject, sent.payload, reply=sent.reply)
            await caught_up(publisher, subscriber)

            assert await queued(incoming) == (sent,)

    async def test_flush_waits_until_the_server_answers(self) -> None:
        async with (
            held_pong_peer() as peer,
            asyncio.timeout(HUNG_TEST_GUARD),
            connect(f"nats://{HOST}:{peer.port}") as client,
        ):
            flushing = asyncio.create_task(client.flush())
            await peer.ping.wait()
            assert not flushing.done()
            peer.release.set()
            await flushing

    async def test_empty_subject_is_rejected_on_publish(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as client:
            with pytest.raises(InvalidSubject):
                await client.publish("")

    async def test_empty_subject_is_rejected_on_subscribe(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as client:
            with pytest.raises(InvalidSubject):
                await client.subscribe("")

    async def test_payload_larger_than_max_payload_is_rejected_and_not_queued(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as publisher, connections() as subscriber:
            incoming = await subscriber.subscribe("events.build")
            await subscriber.flush()
            oversized = b"x" * (publisher.max_payload + 1)
            with pytest.raises(PayloadTooLarge):
                await publisher.publish("events.build", oversized)
            await caught_up(publisher, subscriber)

            assert await queued(incoming) == ()
