"""An acknowledgement is applied before the call returns."""

from __future__ import annotations

import pytest

from agentmesh.bus.client import Connection
from agentmesh.bus.consumers import Consumer, Delivery, add_consumer
from agentmesh.bus.errors import Timeout
from agentmesh.bus.streams import add_stream, publish
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream


async def _pulled(
    connection: Connection, *, ack_wait: float | None = None
) -> tuple[Consumer, Delivery]:
    """Store one payload and pull it, leaving the delivery unanswered."""
    await add_stream(
        connection,
        "agents",
        ["agent.>"],
        max_bytes=connection.max_payload,
        timeout=HUNG_TEST_GUARD,
    )
    await publish(connection, "agent.worker", b"job", timeout=HUNG_TEST_GUARD)
    consumer = await add_consumer(
        connection,
        "agents",
        "reader",
        "agent.worker",
        ack_wait=ack_wait,
        timeout=HUNG_TEST_GUARD,
    )
    return consumer, await consumer.next(0)


class TestAck:
    async def test_ack_leaves_an_immediate_pull_empty(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            consumer, delivery = await _pulled(connection)

            await delivery.ack(timeout=HUNG_TEST_GUARD)
            await delivery.nak(timeout=HUNG_TEST_GUARD)
            with pytest.raises(Timeout):
                await consumer.next(0)

    async def test_immediate_nak_is_available_to_an_immediate_pull(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            consumer, delivery = await _pulled(connection)

            await delivery.nak(timeout=HUNG_TEST_GUARD)

            assert (await consumer.next(0)).payload == delivery.payload

    async def test_delayed_nak_is_not_immediate_and_is_delivered_later(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            consumer, delivery = await _pulled(connection, ack_wait=HUNG_TEST_GUARD * 2)

            await delivery.nak(delay=1, timeout=HUNG_TEST_GUARD)
            with pytest.raises(Timeout):
                await consumer.next(0)

            assert (await consumer.next(HUNG_TEST_GUARD)).payload == delivery.payload

    async def test_term_of_the_only_message_leaves_an_immediate_pull_empty(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            consumer, delivery = await _pulled(connection)

            await delivery.term(timeout=HUNG_TEST_GUARD)
            await delivery.nak(timeout=HUNG_TEST_GUARD)
            with pytest.raises(Timeout):
                await consumer.next(0)

    async def test_in_progress_then_ack_leaves_an_immediate_pull_empty(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            consumer, delivery = await _pulled(connection)

            await delivery.in_progress(timeout=HUNG_TEST_GUARD)
            await delivery.ack(timeout=HUNG_TEST_GUARD)
            await delivery.nak(timeout=HUNG_TEST_GUARD)
            with pytest.raises(Timeout):
                await consumer.next(0)

    async def test_unacked_message_is_delivered_again_after_ack_wait(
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
            await publish(connection, "agent.worker", b"job", timeout=HUNG_TEST_GUARD)
            consumer = await add_consumer(
                connection,
                "agents",
                "reader",
                "agent.worker",
                ack_wait=0.5,
                timeout=HUNG_TEST_GUARD,
            )
            delivery = await consumer.next(0)

            again = await consumer.next(HUNG_TEST_GUARD)

        assert (again.subject, again.payload, again.sequence) == (
            delivery.subject,
            delivery.payload,
            delivery.sequence,
        )
