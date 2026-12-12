"""Creating a stream stores the subjects the caller named, within the caller's limits."""

from __future__ import annotations

from collections.abc import Sequence
from typing import cast

import pytest

from agentmesh.bus.consumers import add_consumer
from agentmesh.bus.errors import NotStored, Rejected, Timeout
from agentmesh.bus.streams import Discard, Stored, add_stream, ensure_stream, publish
from agentmesh.contract.subjects import MESH_STREAM, stream_subjects
from tests.toolkit.clients import OpenConnection
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream


class TestStream:
    async def test_empty_subjects_are_refused_and_the_name_is_not_captured(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            with pytest.raises(Rejected):
                await add_stream(
                    connection,
                    "agents",
                    [],
                    max_bytes=connection.max_payload,
                    timeout=HUNG_TEST_GUARD,
                )
            with pytest.raises(NotStored):
                await publish(connection, "agents", b"hello", timeout=HUNG_TEST_GUARD)

    async def test_a_subject_string_is_refused_and_not_split(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            with pytest.raises(Rejected):
                await add_stream(
                    connection,
                    "agents",
                    cast(Sequence[str], "jobs"),
                    max_bytes=connection.max_payload,
                    timeout=HUNG_TEST_GUARD,
                )
            with pytest.raises(NotStored):
                await publish(connection, "j", b"letter", timeout=HUNG_TEST_GUARD)

    async def test_overlapping_subjects_are_refused_and_the_first_stream_still_stores(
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
                await add_stream(
                    connection,
                    "archive",
                    ["agent.worker"],
                    max_bytes=connection.max_payload,
                    timeout=HUNG_TEST_GUARD,
                )

            assert await publish(
                connection, "agent.worker", b"kept", timeout=HUNG_TEST_GUARD
            ) == Stored(stream="agents", sequence=1)

    async def test_max_msgs_one_keeps_the_newest_when_discarding_old(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "agents",
                ["agent.>"],
                max_msgs=1,
                max_bytes=connection.max_payload,
                discard=Discard.OLD,
                timeout=HUNG_TEST_GUARD,
            )
            await publish(connection, "agent.worker", b"first", timeout=HUNG_TEST_GUARD)
            await publish(
                connection, "agent.worker", b"second", timeout=HUNG_TEST_GUARD
            )
            consumer = await add_consumer(
                connection, "agents", "reader", "agent.worker", timeout=HUNG_TEST_GUARD
            )

            delivery = await consumer.next(0)
            with pytest.raises(Timeout):
                await consumer.next(0)

        assert (delivery.subject, delivery.payload, delivery.sequence) == (
            "agent.worker",
            b"second",
            2,
        )

    async def test_max_msgs_one_refuses_the_newest_when_discarding_new(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "agents",
                ["agent.>"],
                max_msgs=1,
                max_bytes=connection.max_payload,
                discard=Discard.NEW,
                timeout=HUNG_TEST_GUARD,
            )
            await publish(connection, "agent.worker", b"first", timeout=HUNG_TEST_GUARD)
            with pytest.raises(Rejected):
                await publish(
                    connection, "agent.worker", b"second", timeout=HUNG_TEST_GUARD
                )
            consumer = await add_consumer(
                connection, "agents", "reader", "agent.worker", timeout=HUNG_TEST_GUARD
            )

            assert (await consumer.next(0)).payload == b"first"

    async def test_add_stream_without_jetstream_is_refused(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as connection:
            with pytest.raises(Rejected):
                await add_stream(
                    connection,
                    "agents",
                    ["agent.>"],
                    max_bytes=connection.max_payload,
                    timeout=HUNG_TEST_GUARD,
                )

    async def test_mesh_refuses_an_existing_stream_that_can_evict_pending_work(
        self, jetstream: OpenJetStream
    ) -> None:
        roots = ("agent",)
        async with jetstream() as connection:
            await add_stream(
                connection,
                MESH_STREAM,
                stream_subjects(roots),
                max_msgs=1,
                timeout=HUNG_TEST_GUARD,
            )
            await publish(
                connection, "agent.worker", b"queued", timeout=HUNG_TEST_GUARD
            )
            with pytest.raises(Rejected, match="retention"):
                await ensure_stream(
                    connection, roots, connection.max_payload, timeout=HUNG_TEST_GUARD
                )
            consumer = await add_consumer(
                connection,
                MESH_STREAM,
                "reader",
                "agent.worker",
                timeout=HUNG_TEST_GUARD,
            )
            assert (await consumer.next(0)).payload == b"queued"
