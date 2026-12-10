"""A durable pull consumer reads what its stream still holds."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.bus.consumers import Consumer, Deliver, add_consumer, bind_consumer
from agentmesh.bus.errors import Rejected, Timeout
from agentmesh.bus.streams import Retention, add_stream, publish
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream


class TestConsume:
    async def test_deliver_all_reads_a_message_stored_before_the_consumer(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "agents",
                ["agent.>"],
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )
            await publish(connection, "agent.worker", b"one", timeout=HUNG_TEST_GUARD)
            consumer = await add_consumer(
                connection,
                "agents",
                "reader",
                "agent.worker",
                deliver=Deliver.ALL,
                timeout=HUNG_TEST_GUARD,
            )

            delivery = await consumer.next(0)

        assert (delivery.subject, delivery.payload, delivery.sequence) == (
            "agent.worker",
            b"one",
            1,
        )

    async def test_deliver_new_reads_nothing_stored_before_it(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "agents",
                ["agent.>"],
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )
            await publish(connection, "agent.worker", b"one", timeout=HUNG_TEST_GUARD)
            consumer = await add_consumer(
                connection,
                "agents",
                "reader",
                "agent.worker",
                deliver=Deliver.NEW,
                timeout=HUNG_TEST_GUARD,
            )

            with pytest.raises(Timeout):
                await consumer.next(0)

    async def test_two_consumers_with_one_filter_both_read_the_message(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "agents",
                ["agent.>"],
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )
            await publish(connection, "agent.worker", b"one", timeout=HUNG_TEST_GUARD)
            first = await add_consumer(
                connection, "agents", "first", "agent.worker", timeout=HUNG_TEST_GUARD
            )
            second = await add_consumer(
                connection, "agents", "second", "agent.worker", timeout=HUNG_TEST_GUARD
            )

            assert (
                (await first.next(0)).payload,
                (await second.next(0)).payload,
            ) == (b"one", b"one")

    async def test_work_queue_consumer_reads_a_message_stored_before_it(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "jobs",
                ["jobs.>"],
                retention=Retention.WORK_QUEUE,
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )
            await publish(connection, "jobs.ship", b"job", timeout=HUNG_TEST_GUARD)
            consumer = await add_consumer(
                connection, "jobs", "shipper", "jobs.ship", timeout=HUNG_TEST_GUARD
            )

            assert (await consumer.next(0)).payload == b"job"

    async def test_work_queue_refuses_a_second_consumer_on_the_same_filter(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "jobs",
                ["jobs.>"],
                retention=Retention.WORK_QUEUE,
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )
            await add_consumer(
                connection, "jobs", "shipper", "jobs.ship", timeout=HUNG_TEST_GUARD
            )

            with pytest.raises(Rejected):
                await add_consumer(
                    connection, "jobs", "other", "jobs.ship", timeout=HUNG_TEST_GUARD
                )

    async def test_work_queue_refuses_deliver_new(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "jobs",
                ["jobs.>"],
                retention=Retention.WORK_QUEUE,
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )

            with pytest.raises(Rejected):
                await add_consumer(
                    connection,
                    "jobs",
                    "shipper",
                    "jobs.ship",
                    deliver=Deliver.NEW,
                    timeout=HUNG_TEST_GUARD,
                )

    async def test_two_bindings_of_one_durable_each_receive_a_payload_once(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as publisher, jetstream() as other:
            await add_stream(
                publisher,
                "jobs",
                ["jobs.>"],
                retention=Retention.WORK_QUEUE,
                max_bytes=publisher.max_payload,
                timeout=HUNG_TEST_GUARD,
            )
            first = await add_consumer(
                publisher, "jobs", "shipper", "jobs.ship", timeout=HUNG_TEST_GUARD
            )
            second = await bind_consumer(
                other, "jobs", "shipper", timeout=HUNG_TEST_GUARD
            )
            await publish(publisher, "jobs.ship", b"p0", timeout=HUNG_TEST_GUARD)
            await publish(publisher, "jobs.ship", b"p1", timeout=HUNG_TEST_GUARD)

            received = {
                (await first.next(timeout=HUNG_TEST_GUARD)).payload,
                (await second.next(timeout=HUNG_TEST_GUARD)).payload,
            }

        assert received == {b"p0", b"p1"}

    async def test_adding_an_existing_consumer_is_refused_and_the_first_receives(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "agents",
                ["agent.>"],
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )
            consumer = await add_consumer(
                connection, "agents", "reader", "agent.worker", timeout=HUNG_TEST_GUARD
            )
            await publish(connection, "agent.worker", b"kept", timeout=HUNG_TEST_GUARD)
            with pytest.raises(Rejected):
                await add_consumer(
                    connection,
                    "agents",
                    "reader",
                    "agent.other",
                    timeout=HUNG_TEST_GUARD,
                )

            assert (await consumer.next(0)).payload == b"kept"

    async def test_overlapping_adds_keep_one_filter(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "agents",
                ["agent.>"],
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )
            results = await asyncio.gather(
                add_consumer(
                    connection, "agents", "reader", "agent.a", timeout=HUNG_TEST_GUARD
                ),
                add_consumer(
                    connection, "agents", "reader", "agent.b", timeout=HUNG_TEST_GUARD
                ),
                return_exceptions=True,
            )
            created = [result for result in results if isinstance(result, Consumer)]
            refused = [result for result in results if isinstance(result, Rejected)]
            assert (len(created), len(refused)) == (1, 1)
            await publish(connection, "agent.a", b"a", timeout=HUNG_TEST_GUARD)
            await publish(connection, "agent.b", b"b", timeout=HUNG_TEST_GUARD)

            got = await created[0].next(0)
            with pytest.raises(Timeout):
                await created[0].next(0)

        assert got.payload in {b"a", b"b"}

    async def test_binding_a_missing_consumer_is_refused(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "agents",
                ["agent.>"],
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )

            with pytest.raises(Rejected):
                await bind_consumer(
                    connection, "agents", "missing", timeout=HUNG_TEST_GUARD
                )
