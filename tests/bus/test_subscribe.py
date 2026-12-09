"""Subscriptions queue matching subjects, and a queue group shares each message."""

from __future__ import annotations

from collections import Counter

from agentmesh.bus.client import Message
from tests.toolkit.clients import OpenConnection, caught_up, queued


class TestSubscribe:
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
            await caught_up(publisher, subscriber)

            assert (await queued(one_token), await queued(rest)) == (
                (build,),
                (build, done),
            )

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
            await caught_up(publisher, first, second)

            delivered = (*await queued(first_jobs), *await queued(second_jobs))
            assert Counter(delivered) == Counter(
                Message(subject="jobs", payload=payload, reply=None)
                for payload in payloads
            )
