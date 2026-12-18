"""Check durable retries, advisories and replay after restart."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING

from opentelemetry import trace

from agentmesh.bridge import Kind, MessageRef
from agentmesh.bus.streams import publish
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import open_mesh
from agentmesh.telemetry import names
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
        if worker.messages.qsize() == 1 and not retried.is_set():
            retried.set()
            raise ValueError("do not export this")

    retried = asyncio.Event()
    owner, worker = Participant(), Participant(fail_once)
    settings = SidecarSettings(ack_wait=1, max_deliver=2, retry_delays=(0.02,))
    async with (
        open_mesh(
            pinned(jetstream=True), settings=settings, jetstream_metrics=True
        ) as mesh,
        asyncio.timeout(HUNG_TEST_GUARD),
    ):
        await owner.spawn(mesh, "owner", can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", can_talk_to=["owner"])
        receipt = await owner.send("worker", "job")
        attempts = await recording.ended(recording.PROCESS_WORKER, count=2)
        assert [s.attributes[names.ATTEMPT] for s in attempts] == [1, 2]
        assert attempts[0].parent == attempts[1].parent
        assert attempts[0].status.status_code == trace.StatusCode.ERROR
        assert not attempts[0].events or all(
            "do not export this" not in str(e.attributes) for e in attempts[0].events
        )
        await worker.reply(await worker.messages.get(), Kind.RESULT, "ok")
        assert await owner.next() == "ok"
        (reply,) = recording.matching(recording.SEND_OWNER, receipt.trace_id)
        recording.assert_child(reply, attempts[1])
        while not recording.points(names.PENDING):
            await asyncio.sleep(0.05)
        assert any(
            (p.attributes or {})[names.EVENT] == "MSG_NAKED"
            for p in recording.points(names.ADVISORIES)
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
    async def fail(text: str) -> None:
        raise ValueError("private")

    owner, worker = Participant(), Participant(fail)
    settings = SidecarSettings(ack_wait=1, max_deliver=2, retry_delays=(0.02,))
    async with (
        open_mesh(
            pinned(jetstream=True), settings=settings, jetstream_metrics=True
        ) as mesh,
        asyncio.timeout(HUNG_TEST_GUARD),
    ):
        await owner.spawn(mesh, "owner", can_talk_to=["worker"])
        await worker.spawn(mesh, "worker")
        await owner.send("worker", "fail")
        async with issued_connection(mesh, "owner") as bus:
            await publish(bus, "agent.worker", b"invalid", timeout=2)
        while True:
            points = recording.points(names.ADVISORIES)
            events = {(p.attributes or {})[names.EVENT] for p in points}
            if {"MSG_TERMINATED", "MAX_DELIVERIES", "MSG_NAKED"} <= events:
                break
            await asyncio.sleep(0.02)
        assert all(
            set(p.attributes or {}) == {names.STREAM, names.EVENT} for p in points
        )
