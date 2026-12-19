"""Follow real broker messages through admission, delivery and later replies."""

from __future__ import annotations

import asyncio
from itertools import pairwise
from typing import TYPE_CHECKING
from uuid import uuid7

import pytest

from agentmesh.bridge import Kind, MessageRef
from agentmesh.contract.protocol import SendReceipt
from agentmesh.spawner import open_mesh, presets
from agentmesh.telemetry import names, trace_scope
from tests.toolkit.meshes import Participant
from tests.toolkit.otelhost import run_host, send_and_replay
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.sidecars import wire_peer
from tests.toolkit.streams import consumer_state

if TYPE_CHECKING:
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]


@pytest.mark.parametrize("durable", [False, True])
async def test_delegation_and_replay(recording: Capture, durable: bool) -> None:
    async with (
        open_mesh(pinned(jetstream=durable)) as mesh,
        asyncio.timeout(HUNG_TEST_GUARD),
    ):
        owner, manager, worker = Participant(), Participant(), Participant()
        await owner.spawn(mesh, "owner", durable=durable, can_talk_to=["manager"])
        await manager.spawn(
            mesh, "manager", durable=durable, can_talk_to=["worker", "owner"]
        )
        await worker.spawn(mesh, "worker", durable=durable, can_talk_to=["manager"])
        secret = "sensitive-payload-178"
        with trace_scope() as identity:
            initial = await owner.send(
                "manager", secret, delegates={"manager": presets.request_reply()}
            )
        parent = await manager.messages.get()
        job = await manager.delegate(parent, "worker", secret)
        work = await worker.messages.get()
        op = uuid7()
        reply = await worker.reply(work, Kind.RESULT, "ok", operation_id=op)
        assert isinstance(reply, SendReceipt)
        assert (await manager.messages.get()).message_id == reply.message_id
        with trace_scope():
            assert (
                await worker.reply(work, Kind.RESULT, "ok", operation_id=op)
            ).trace_id == identity
        assert initial.trace_id == job.trace_id == reply.trace_id == identity
        (opening,) = recording.matching(names.TASK_START, identity)
        (send,) = recording.matching("send agent.worker", identity)
        (delivery,) = await recording.ended(recording.PROCESS_WORKER, identity)
        manager_turns = await recording.ended("process agent.manager", identity, 2)
        first, second = recording.matching("send agent.manager", identity)
        chain = [
            opening,
            first,
            manager_turns[0],
            send,
            delivery,
            second,
            manager_turns[1],
        ]
        for before, after in pairwise(chain):
            recording.assert_child(after, before)
        assert [
            (
                s.attributes[names.SENDER],
                s.attributes[names.RECIPIENT],
                s.attributes[names.KIND],
            )
            for s in chain[1:]
        ] == [
            ("owner", "manager", Kind.REQUEST),
            ("owner", "manager", Kind.REQUEST),
            ("manager", "worker", Kind.REQUEST),
            ("manager", "worker", Kind.REQUEST),
            ("worker", "manager", Kind.RESULT),
            ("worker", "manager", Kind.RESULT),
        ]
        logs = recording.logs.get_finished_logs()
        assert any(entry.log_record.trace_id == identity.int for entry in logs)
        recording.assert_absent(secret)
        assert sum(p.value for p in recording.points(names.SENT)) == 3


@pytest.mark.parametrize("durable", [False, True])
async def test_wait_reverse_after_257_tasks(recording: Capture, durable: bool) -> None:
    async with open_mesh(pinned(jetstream=durable)) as mesh:
        owner, worker = Participant(), Participant()
        await owner.spawn(mesh, "owner", durable=durable, can_talk_to=["worker"])
        handle = await worker.spawn(
            mesh, "worker", durable=durable, can_talk_to=["owner"]
        )
        refs = []
        async with wire_peer(worker.path) as peer:
            for i in range(257):
                async with asyncio.timeout(HUNG_TEST_GUARD):
                    await peer.start_wait()
                    receipt = await owner.send("worker", str(i))
                    m = await peer.delivery()
                assert m.trace_id == receipt.trace_id
                reference = MessageRef(
                    conversation_id=m.conversation_id, message_id=m.id
                )
                refs.append((m.trace_id, reference))
            if durable:
                await consumer_state(mesh, handle, len(refs), 0)
            await recording.ended(recording.PROCESS_WORKER, count=len(refs))
        assert worker.turns.empty()
        for identity, reference in (refs[-1], refs[0]):
            (delivery,) = recording.matching(recording.PROCESS_WORKER, identity)
            reply = await worker.reply(reference, Kind.RESULT, "done")
            assert await owner.next() == "done"
            assert reply.trace_id == identity
            (span,) = recording.matching(recording.SEND_OWNER, identity)
            recording.assert_child(span, delivery)
        await handle.stop()
        await worker.spawn(mesh, "worker", durable=durable, can_talk_to=["owner"])
        identity, reference = refs[1]
        await worker.reply(reference, Kind.RESULT, "new")
        assert await owner.next() == "new"
        (span,) = recording.matching(recording.SEND_OWNER, identity)
        (opening,) = recording.matching(names.TASK_START, identity)
        recording.assert_child(span, opening)


def test_unavailable_collector_preserves_delivery_and_replay(held_port: int) -> None:
    identity, sent, received, repeated, replay, message = run_host(
        send_and_replay, f"http://127.0.0.1:{held_port}"
    )
    assert (received, repeated, replay, message) == (sent, sent, identity, "job")
