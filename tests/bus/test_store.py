"""A publish waits until the server has stored the payload."""

from __future__ import annotations

import pytest

from agentmesh.bus.errors import InvalidSubject, NotStored, PayloadTooLarge
from agentmesh.bus.streams import Stored, add_stream, publish
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream


class TestStore:
    async def test_publish_returns_the_stream_and_sequence_one(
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

            assert await publish(
                connection, "agent.worker", b"hello", timeout=HUNG_TEST_GUARD
            ) == Stored(stream="agents", sequence=1)

    async def test_payload_over_max_payload_is_refused_and_a_later_publish_stores(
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
            oversized = b"x" * (connection.max_payload + 1)
            with pytest.raises(PayloadTooLarge):
                await publish(
                    connection, "agent.worker", oversized, timeout=HUNG_TEST_GUARD
                )

            assert await publish(
                connection, "agent.worker", b"fits", timeout=HUNG_TEST_GUARD
            ) == Stored(stream="agents", sequence=1)

    async def test_empty_subject_is_refused(self, jetstream: OpenJetStream) -> None:
        async with jetstream() as connection:
            await add_stream(
                connection,
                "agents",
                ["agent.>"],
                max_bytes=connection.max_payload,
                timeout=HUNG_TEST_GUARD,
            )
            with pytest.raises(InvalidSubject):
                await publish(connection, "", b"hello", timeout=HUNG_TEST_GUARD)

    async def test_publish_with_no_stream_is_not_stored(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as connection:
            with pytest.raises(NotStored):
                await publish(
                    connection, "agent.worker", b"hello", timeout=HUNG_TEST_GUARD
                )
