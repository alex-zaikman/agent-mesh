"""Subscriptions queue matching subjects, and a queue group shares each message."""

from __future__ import annotations

import asyncio
from collections import Counter

from agentmesh.bus.client import Message
from agentmesh.bus.errors import Timeout
from tests.toolkit.clients import OpenConnection, queued
from tests.toolkit.processes import HUNG_TEST_GUARD


class TestSubscribe:
    async def test_ordered_ingress_continues_after_a_receiver_raises(
        self, connections: OpenConnection
    ) -> None:
        received: asyncio.Queue[Message] = asyncio.Queue()
        subject = "events.core"
        refused = b"refused"
        deliverable = b"next"

        def receive(message: Message) -> None:
            if message.payload == refused:
                raise ValueError("private receiver details")
            received.put_nowait(message)

        async with (
            connections() as publisher,
            connections(on_core_message=receive) as subscriber,
        ):
            await subscriber.subscribe(subject)
            await subscriber.flush()
            await publisher.publish(subject, refused)
            await publisher.publish(subject, deliverable)
            await publisher.flush()
            async with asyncio.timeout(HUNG_TEST_GUARD):
                assert await received.get() == Message(subject, deliverable, None)

    async def test_star_receives_one_token_and_rest_receives_both_in_order(
        self, connections: OpenConnection
    ) -> None:
        build = Message(subject="events.build", payload=b"build", reply=None)
        done = Message(subject="events.build.done", payload=b"done", reply=None)

        async with connections() as publisher, connections() as subscriber:
            one_token = await subscriber.subscribe("events.*")
            rest = await subscriber.subscribe("events.>")
            await subscriber.flush()
            await publisher.publish(build.subject, build.payload)
            await publisher.publish(done.subject, done.payload)
            await connections.caught_up(publisher, subscriber)

            assert (await queued(one_token), await queued(rest)) == (
                (build,),
                (build, done),
            )

    async def test_two_subscribers_without_a_queue_both_receive_the_message(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"once", reply=None)

        async with (
            connections() as publisher,
            connections() as first,
            connections() as second,
        ):
            one = await first.subscribe(sent.subject)
            two = await second.subscribe(sent.subject)
            await first.flush()
            await second.flush()
            await publisher.publish(sent.subject, sent.payload)
            await connections.caught_up(publisher, first, second)

            assert (await queued(one), await queued(two)) == ((sent,), (sent,))

    async def test_queue_group_members_together_receive_each_payload_once(
        self, connections: OpenConnection
    ) -> None:
        payloads = (b"one", b"two", b"three", b"four")

        async with (
            connections() as publisher,
            connections() as first,
            connections() as second,
        ):
            first_jobs = await first.subscribe("jobs", queue="workers")
            second_jobs = await second.subscribe("jobs", queue="workers")
            await first.flush()
            await second.flush()
            for payload in payloads:
                await publisher.publish("jobs", payload)
            await connections.caught_up(publisher, first, second)

            delivered = (*await queued(first_jobs), *await queued(second_jobs))
            assert Counter(delivered) == Counter(
                Message(subject="jobs", payload=payload, reply=None, group="workers")
                for payload in payloads
            )

    async def test_one_queued_message_satisfies_only_one_next_zero(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"one", reply=None)

        async with connections() as publisher, connections() as subscriber:
            incoming = await subscriber.subscribe(sent.subject)
            await subscriber.flush()
            await publisher.publish(sent.subject, sent.payload)
            await connections.caught_up(publisher, subscriber)
            async with asyncio.timeout(HUNG_TEST_GUARD):
                results = await asyncio.gather(
                    incoming.next(timeout=0),
                    incoming.next(timeout=0),
                    return_exceptions=True,
                )

        messages = [item for item in results if isinstance(item, Message)]
        timeouts = [item for item in results if isinstance(item, Timeout)]
        assert messages == [sent]
        assert len(timeouts) == 1
