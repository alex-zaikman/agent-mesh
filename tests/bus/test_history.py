"""Exercise bounded history, subject contention and loss of the broker store."""

from __future__ import annotations

import sys
from uuid import uuid7

import pytest

from tachles.bus.client import _jetstream
from tachles.bus.errors import Rejected, StreamFull
from tachles.bus.history import PositionChanged, TaskStream, grow, provision, reopen
from tachles.contract.subjects import TaskSubjects
from tests.toolkit.history import HISTORY_BYTES
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream


class TestHistory:
    async def test_task_suffix_skips_interleaved_subjects_and_stops_at_observed_end(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            a, b = uuid7(), uuid7()
            assert await stream.append(a, 0, b"one") == 2
            assert await stream.append(b, 0, b"other") == 3
            assert await stream.append(a, 2, b"two") == 4
            assert [m.data async for m in stream.read(1, 3, a)] == [b"one"]
            assert [m.data async for m in stream.read(2, 4, a)] == [b"two"]
            assert [m.data async for m in stream.read(3, 4, b)] == []
            assert [m.data async for m in stream.read(1, 4)] == [
                b"one",
                b"other",
                b"two",
            ]

    async def test_wrong_predecessor_is_rejected(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            task = uuid7()
            assert await stream.append(task, 0, b"one") == 2
            with pytest.raises(PositionChanged):
                await stream.append(task, 3, b"wrong predecessor")
            assert [m.data async for m in stream.read(1, 2)] == [b"one"]

    async def test_refusal_keeps_the_prefix_and_leaves_space_for_smaller_writes(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            capacity = 4096
            await provision(stream, capacity)
            large = bytes(capacity)
            task = uuid7()
            with pytest.raises(StreamFull):
                await stream.append(task, 0, large)
            assert await stream.append(task, 0, b"small") == 2
            js = _jetstream(conn, HUNG_TEST_GUARD)
            info = await js.stream_info(stream.subjects.stream)
            assert info.config.max_bytes == capacity
            assert await stream.position() == 2
            assert [m.data async for m in stream.read(1, 2)] == [b"small"]

    async def test_capacity_cannot_shrink(self, jetstream: OpenJetStream) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            capacity = 4096
            await provision(stream, capacity)
            with pytest.raises(Rejected):
                await grow(stream, 1024)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            info = await js.stream_info(stream.subjects.stream)
            assert info.config.max_bytes == capacity

    async def test_capacity_cannot_exceed_available_storage(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            capacity = 4096
            await provision(stream, capacity)
            with pytest.raises(Rejected, match="insufficient storage"):
                await grow(stream, sys.maxsize)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            info = await js.stream_info(stream.subjects.stream)
            assert info.config.max_bytes == capacity

    async def test_capacity_can_increase_on_verified_history(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, 4096)
            await grow(stream, HISTORY_BYTES)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            grown = await js.stream_info(stream.subjects.stream)
            assert grown.config.max_bytes == HISTORY_BYTES

    async def test_grow_retry_succeeds_when_capacity_already_matches(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, 4096)
            await grow(stream, HISTORY_BYTES)
            await grow(stream, HISTORY_BYTES)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            info = await js.stream_info(stream.subjects.stream)
            assert info.config.max_bytes == HISTORY_BYTES
            assert await stream.position() == 1

    async def test_missing_stream_blocks_reopen(self, jetstream: OpenJetStream) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            with pytest.raises(Rejected):
                await reopen(stream)
            with pytest.raises(Rejected):
                await stream.position()

    async def test_reopen_accepts_provisioned_history(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            await reopen(stream)
            assert await stream.position() == 1

    async def test_reopen_does_not_recreate_deleted_history(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            await _jetstream(conn, HUNG_TEST_GUARD).delete_stream(
                stream.subjects.stream
            )
            with pytest.raises(Rejected):
                await reopen(stream)
            with pytest.raises(Rejected):
                await stream.position()

    async def test_duplicate_provision_is_rejected(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, 4096)
            with pytest.raises(Rejected, match="already exists"):
                await provision(stream, 4096)

    async def test_empty_replacement_blocks_reopen(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            await provision(stream, 4096)
            name = stream.subjects.stream
            original = await js.stream_info(name)
            await js.delete_stream(name)
            await js.add_stream(original.config)
            with pytest.raises(Rejected, match="incomplete"):
                await stream.position()

    async def test_marker_bytes_on_a_task_subject_block_reopen(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            await provision(stream, 4096)
            name = stream.subjects.stream
            original = await js.stream_info(name)
            await js.delete_stream(name)
            await js.add_stream(original.config)
            await js.publish(stream.subjects.task(uuid7()), stream.subjects.mesh.bytes)
            with pytest.raises(Rejected, match="identity"):
                await stream.position()

    async def test_unbounded_history_blocks_reopen(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            name = stream.subjects.stream
            original = await js.stream_info(name)
            await js.delete_stream(name)
            await js.add_stream(original.config.evolve(max_bytes=-1))
            await js.publish(stream.subjects.marker, stream.subjects.mesh.bytes)
            with pytest.raises(Rejected, match="unbounded"):
                await stream.position()

    async def test_wrong_identity_blocks_reopen(self, jetstream: OpenJetStream) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            await provision(stream, 4096)
            name = stream.subjects.stream
            original = await js.stream_info(name)
            await js.delete_stream(name)
            await js.add_stream(original.config)
            await js.publish(stream.subjects.marker, uuid7().bytes)
            with pytest.raises(Rejected, match="identity"):
                await stream.position()

    @pytest.mark.parametrize(("delete", "purge"), [(False, True), (True, False)])
    async def test_valid_marker_cannot_make_erasable_history_safe(
        self, jetstream: OpenJetStream, delete: bool, purge: bool
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            name = stream.subjects.stream
            original = await js.stream_info(name)
            await js.delete_stream(name)
            await js.add_stream(
                original.config.evolve(deny_delete=delete, deny_purge=purge)
            )
            await js.publish(stream.subjects.marker, stream.subjects.mesh.bytes)
            with pytest.raises(Rejected, match="unsafe"):
                await stream.position()

    async def test_async_persist_mode_cannot_make_history_safe(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            js = _jetstream(conn, HUNG_TEST_GUARD)
            name = stream.subjects.stream
            original = await js.stream_info(name)
            await js.delete_stream(name)
            await js.add_stream(original.config.evolve(persist_mode="async"))
            await js.publish(stream.subjects.marker, stream.subjects.mesh.bytes)
            with pytest.raises(Rejected, match="unsafe"):
                await stream.position()
