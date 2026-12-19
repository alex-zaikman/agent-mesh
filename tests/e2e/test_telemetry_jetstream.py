"""Check durable retries, advisories and replay after restart."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING

from opentelemetry import trace

from agentmesh.bridge import Kind, MessageRef
from agentmesh.bus.streams import publish
from agentmesh.contract.subjects import (
    AGENT_PREFIX,
    MESH_STREAM,
    ConsumerEvent,
    agent_subject,
)
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import open_mesh
from agentmesh.telemetry import names
from tests.toolkit.jetstream_metrics import controlled_polls, manual_consumer
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.sidecars import wire_peer
from tests.toolkit.streams import consumer_state, issued_connection

if TYPE_CHECKING:
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]


async def test_redelivery_and_advisories(recording: Capture) -> None:
    async def fail_once(text: str) -> None:
        if not retried.is_set():
            retried.set()
            raise ValueError("do not export this")

    retried = asyncio.Event()
    owner, worker = Participant(), Participant(fail_once)
    # JetStream owns the retry delay. Completion is observed at the second handoff.
    settings = SidecarSettings(max_deliver=2, retry_delays=(0.01,))
    async with (
        open_mesh(
            pinned(jetstream=True), settings=settings, jetstream_metrics=True
        ) as mesh,
        asyncio.timeout(HUNG_TEST_GUARD),
    ):
        await owner.spawn(mesh, "owner", can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", can_talk_to=["owner"])
        receipt = await owner.send("worker", "job")
        attempts = await recording.ended(
            recording.PROCESS_WORKER, receipt.trace_id, count=2
        )
        assert [s.attributes[names.ATTEMPT] for s in attempts] == [1, 2]
        (send,) = recording.matching("send agent.worker", receipt.trace_id)
        for attempt in attempts:
            recording.assert_child(attempt, send)
        assert attempts[0].status.status_code == trace.StatusCode.ERROR
        assert attempts[1].status.status_code != trace.StatusCode.ERROR
        recording.assert_absent("do not export this")
        first, retry = await worker.messages.get(), await worker.messages.get()
        assert (first.delivery_attempt, retry.delivery_attempt) == (1, 2)
        original = MessageRef(
            message_id=first.message_id, conversation_id=first.conversation_id
        )
        await worker.reply(original, Kind.RESULT, "ok")
        assert await owner.next() == "ok"
        (reply,) = recording.matching(recording.SEND_OWNER, receipt.trace_id)
        recording.assert_child(reply, attempts[1])
        (nak,) = await recording.advisory_points(ConsumerEvent.NAKED)
        assert (nak.attributes, nak.value) == (
            {names.EVENT: ConsumerEvent.NAKED, names.STREAM: MESH_STREAM},
            1,
        )


async def test_acknowledged_reply_after_cold_restart(
    recording: Capture, tmp_path: Path
) -> None:
    config = pinned(jetstream=True, store_dir=tmp_path)
    owner, worker = Participant(), Participant()
    async with open_mesh(config) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        await owner.spawn(mesh, "owner", can_talk_to=["worker"])
        handle = await worker.spawn(mesh, "worker", can_talk_to=["owner"])
        async with wire_peer(worker.path) as peer:
            await peer.start_wait()
            receipt = await owner.send("worker", "original")
            message = await peer.delivery()
            await consumer_state(mesh, handle, 1, 0)
        await recording.ended(recording.PROCESS_WORKER, receipt.trace_id)
    async with open_mesh(config) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        await owner.spawn(mesh, "owner", can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", can_talk_to=["owner"])
        ref = MessageRef(conversation_id=message.conversation_id, message_id=message.id)
        reply = await worker.reply(ref, Kind.RESULT, "ok")
        assert reply.trace_id == receipt.trace_id
        assert await owner.next() == "ok"
        (opening,) = recording.matching(names.TASK_START, receipt.trace_id)
        (send,) = recording.matching(recording.SEND_OWNER, receipt.trace_id)
        recording.assert_child(send, opening)


async def test_exhaustion_and_termination(recording: Capture) -> None:
    owner = Participant()
    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        open_mesh(
            pinned(jetstream=True),
            settings=SidecarSettings(max_deliver=1),
            jetstream_metrics=True,
        ) as mesh,
    ):
        await owner.spawn(mesh, "owner", can_talk_to=["worker", "reader"])
        await Participant().spawn(mesh, "worker")
        async with manual_consumer(mesh, "reader") as consumer:
            await owner.send("reader", "exhaust")
            delivery = await consumer.next(0)
            await delivery.nak(timeout=HUNG_TEST_GUARD)
            await owner.send("reader", "marker")
            marker = await consumer.next(0)
            assert marker.sequence > delivery.sequence
            await marker.ack(timeout=HUNG_TEST_GUARD)
        async with issued_connection(mesh, "owner") as bus:
            await publish(
                bus, agent_subject("worker"), b"invalid", timeout=HUNG_TEST_GUARD
            )
        points = await recording.advisory_points(*ConsumerEvent)
        assert {
            ((point.attributes or {})[names.EVENT], point.value) for point in points
        } == {(event, 1) for event in ConsumerEvent}
        assert all(
            set(p.attributes or {}) == {names.STREAM, names.EVENT} for p in points
        )


async def test_gauges_follow_shared_consumer_grants(recording: Capture) -> None:
    settings = SidecarSettings(durable_roots=(AGENT_PREFIX, "jobs"))
    pool = {"queue_group": "workers", "listen_to": ["jobs.run"]}
    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        open_mesh(pinned(jetstream=True), settings=settings) as mesh,
        controlled_polls(mesh) as polls,
    ):
        assert not recording.points(names.PENDING)
        first = await Participant().spawn(mesh, "first", **pool)
        second = await Participant().spawn(mesh, "second", **pool)
        await polls.refresh()
        pending = recording.points(names.PENDING)
        assert len(pending) == 3
        assert [
            p.value
            for p in pending
            if (p.attributes or {})[names.CONSUMER] == "workers"
        ] == [0]
        await first.stop()
        await polls.refresh()
        assert len(recording.points(names.ACK_PENDING)) == 2
        await second.stop()
        await polls.refresh()
        assert not recording.points(names.PENDING)
        assert not recording.points(names.ACK_PENDING)
        assert [p.value for p in recording.points(names.MESSAGES)] == [0]
        assert [p.value for p in recording.points(names.BYTES)] == [0]


async def test_gauges_distinguish_waiting_and_unacknowledged_messages(
    recording: Capture,
) -> None:
    owner = Participant()
    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        open_mesh(pinned(jetstream=True)) as mesh,
        controlled_polls(mesh) as polls,
        manual_consumer(mesh, "reader") as consumer,
    ):
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["reader"])
        await owner.send("reader", "job")
        await polls.refresh()
        assert [p.value for p in recording.points(names.MESSAGES)] == [1]
        (size,) = recording.points(names.BYTES)
        assert size.value > 0
        assert [p.value for p in recording.points(names.PENDING)] == [1]
        assert [p.value for p in recording.points(names.ACK_PENDING)] == [0]

        delivery = await consumer.next(0)
        await polls.refresh()
        assert [p.value for p in recording.points(names.PENDING)] == [0]
        assert [p.value for p in recording.points(names.ACK_PENDING)] == [1]

        await delivery.ack(timeout=HUNG_TEST_GUARD)
        await polls.refresh()
        assert [p.value for p in recording.points(names.PENDING)] == [0]
        assert [p.value for p in recording.points(names.ACK_PENDING)] == [0]


async def test_gauges_total_only_live_meshes(recording: Capture) -> None:
    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        open_mesh(pinned(jetstream=True)) as first,
        controlled_polls(first) as first_polls,
        manual_consumer(first, "reader"),
    ):
        async with (
            open_mesh(pinned(jetstream=True)) as second,
            controlled_polls(second) as second_polls,
            manual_consumer(second, "reader"),
        ):
            for mesh, polls, count in (
                (first, first_polls, 1),
                (second, second_polls, 2),
            ):
                owner = Participant()
                await owner.spawn(mesh, "owner", durable=False, can_talk_to=["reader"])
                for _ in range(count):
                    await owner.send("reader", "job")
                await polls.refresh()
            assert [p.value for p in recording.points(names.PENDING)] == [3]
            assert [p.value for p in recording.points(names.MESSAGES)] == [3]
        assert [p.value for p in recording.points(names.PENDING)] == [1]
        assert [p.value for p in recording.points(names.MESSAGES)] == [1]
