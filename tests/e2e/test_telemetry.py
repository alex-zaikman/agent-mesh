"""Follow real broker messages through admission, delivery and later replies."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid7

import pytest
from opentelemetry import trace

from agentmesh.bridge import Kind, MessageRef
from agentmesh.bus.streams import publish
from agentmesh.contract.protocol import Refused, SendReceipt
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import SpawnContract, open_mesh, presets
from agentmesh.telemetry import names, trace_scope
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.meshes import Participant
from tests.toolkit.otelhost import outage, run_host
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.sidecars import wire_peer
from tests.toolkit.streams import consumer_state, issued_connection

if TYPE_CHECKING:
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]

# Pin the names customers query independently of the production formatter.
PROCESS_WORKER = "process agent.worker"
SEND_OWNER = "send agent.owner"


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
        (delivery,) = await recording.ended(PROCESS_WORKER, identity)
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
    async with open_mesh(pinned(jetstream=durable)) as mesh, asyncio.timeout(60):
        owner, worker = Participant(), Participant()
        await owner.spawn(mesh, "owner", durable=durable, can_talk_to=["worker"])
        handle = await worker.spawn(
            mesh, "worker", durable=durable, can_talk_to=["owner"]
        )
        refs = []
        async with wire_peer(worker.path) as peer:
            for i in range(257):
                await peer.start_wait()
                receipt = await owner.send("worker", str(i))
                m = await peer.delivery()
                assert m.trace_id == receipt.trace_id
                refs.append(
                    (
                        m.trace_id,
                        MessageRef(conversation_id=m.conversation_id, message_id=m.id),
                    )
                )
            if durable:
                await consumer_state(mesh, handle, len(refs), 0)
            await recording.ended(PROCESS_WORKER, count=len(refs))
        assert worker.turns.empty()
        for identity, reference in (refs[-1], refs[0]):
            (delivery,) = recording.matching(PROCESS_WORKER, identity)
            reply = await worker.reply(reference, Kind.RESULT, "done")
            assert await owner.next() == "done"
            assert reply.trace_id == identity
            (span,) = recording.matching(SEND_OWNER, identity)
            recording.assert_child(span, delivery)
        await handle.stop()
        await worker.spawn(mesh, "worker", durable=durable, can_talk_to=["owner"])
        identity, reference = refs[1]
        await worker.reply(reference, Kind.RESULT, "new")
        assert await owner.next() == "new"
        (span,) = recording.matching(SEND_OWNER, identity)
        (opening,) = recording.matching(names.TASK_START, identity)
        recording.assert_child(span, opening)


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
        attempts = await recording.ended(PROCESS_WORKER, count=2)
        assert [s.attributes[names.ATTEMPT] for s in attempts] == [1, 2]
        assert attempts[0].parent == attempts[1].parent
        assert attempts[0].status.status_code == trace.StatusCode.ERROR
        assert not attempts[0].events or all(
            "do not export this" not in str(e.attributes) for e in attempts[0].events
        )
        await worker.reply(await worker.messages.get(), Kind.RESULT, "ok")
        assert await owner.next() == "ok"
        (reply,) = recording.matching(SEND_OWNER, receipt.trace_id)
        recording.assert_child(reply, attempts[1])
        while not recording.points(names.PENDING):
            await asyncio.sleep(0.05)
        assert any(
            (p.attributes or {})[names.EVENT] == "MSG_NAKED"
            for p in recording.points(names.ADVISORIES)
        )


@pytest.mark.parametrize("adapter", ["codex", "claude", "cursor"])
async def test_harness_isolation(
    recording: Capture, tmp_path: Path, adapter: str
) -> None:
    config = Harnesses(tmp_path).config("worker")
    config = replace(
        config,
        env={
            "CAPTURE_TELEMETRY": "1",
            "OTEL_EXPORTER_OTLP_HEADERS": "secret",
            "OTEL_EXPORTER_OTLP_ENDPOINT": "http://host",
            "TRACEPARENT": "stale",
        },
    )
    owner = Participant()
    async with open_mesh(pinned()) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        await mesh.spawn_harness(
            SpawnContract("worker", ["owner"]), harness=adapter, config=config
        )
        receipt = await owner.send("worker", "job")
        (span,) = await recording.ended(PROCESS_WORKER, receipt.trace_id)
        env = json.loads((config.workspace / "telemetry.json").read_text())
        assert not any(k.startswith("OTEL_EXPORTER_") for k in env)
        if adapter == "cursor":
            assert env["AGENTMESH_TRACE_ID"] == receipt.trace_id.hex
        else:
            assert span.context is not None
            assert env["TRACEPARENT"].split("-")[1:3] == [
                receipt.trace_id.hex,
                trace.format_span_id(span.context.span_id),
            ]
        assert span.attributes[names.INPUT] == 17
        assert span.attributes[names.OUTPUT] == 6
        assert sum(p.value for p in recording.points(names.TOKENS)) == 23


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
        await recording.ended(PROCESS_WORKER, receipt.trace_id)
    async with open_mesh(config) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        await owner.spawn(mesh, "owner", can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", can_talk_to=["owner"])
        ref = MessageRef(conversation_id=message.conversation_id, message_id=message.id)
        reply = await worker.reply(ref, Kind.RESULT, "ok")
        assert reply.trace_id == receipt.trace_id
        assert await owner.next() == "ok"
        (opening,) = recording.matching(names.TASK_START, receipt.trace_id)
        (send,) = recording.matching(SEND_OWNER, receipt.trace_id)
        recording.assert_child(send, opening)


async def test_launch_and_denial_are_isolated(recording: Capture) -> None:
    owner, worker = Participant(), Participant()
    async with open_mesh(pinned()) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        with trace_scope() as setup:
            await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
            await worker.spawn(mesh, "worker", durable=False)
        denied = await owner.send("other", "private")
        (refused,) = recording.matching("send agent.other", denied.trace_id)
        assert isinstance(denied, Refused)
        assert refused.status.status_code == trace.StatusCode.ERROR
        assert refused.attributes[names.ERROR] == denied.code
        assert sum(p.value for p in recording.points(names.REFUSALS)) == 1
        receipt = await owner.send("worker", "ok")
        assert receipt.trace_id not in (setup, denied.trace_id)
        await recording.ended(PROCESS_WORKER, receipt.trace_id)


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


@pytest.mark.parametrize("adapter", ["claude", "codex", "cursor", "app-server"])
async def test_agent_endpoint(tmp_path: Path, adapter: str, recording: Capture) -> None:
    config = Harnesses(tmp_path).config("worker")
    endpoint = "http://127.0.0.1:51980"
    config = replace(
        config,
        agent_telemetry_endpoint=endpoint,
        native_approvals=adapter == "app-server",
        env={"CAPTURE_TELEMETRY": "1"},
    )
    async with open_mesh(pinned()) as mesh, asyncio.timeout(HUNG_TEST_GUARD):
        owner = Participant()
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        contract = SpawnContract("worker", ["owner"])
        if adapter in ("cursor", "app-server"):
            with pytest.raises(ValueError, match="unsupported agent telemetry"):
                await mesh.spawn_harness(
                    contract,
                    harness="codex" if adapter == "app-server" else adapter,
                    config=config,
                )
            return
        await mesh.spawn_harness(contract, harness=adapter, config=config)
        job = await owner.send("worker", "job")
        await recording.ended(PROCESS_WORKER, job.trace_id)
        env = json.loads((config.workspace / "telemetry.json").read_text())
        assert env["TRACEPARENT"].split("-")[1] == job.trace_id.hex
        if adapter == "claude":
            assert env["OTEL_EXPORTER_OTLP_ENDPOINT"] == endpoint
            assert env["CLAUDE_CODE_ENABLE_TELEMETRY"] == "1"
            assert env["OTEL_EXPORTER_OTLP_PROTOCOL"] == "http/protobuf"
            assert all(
                env[f"OTEL_{signal}_EXPORTER"] == "otlp"
                for signal in ("LOGS", "METRICS", "TRACES")
            )
        else:
            assert "--ignore-user-config" in env["arguments"]
            for signal in ("logs", "traces"):
                assert any(
                    f"{endpoint}/v1/{signal}" in arg and 'protocol="binary"' in arg
                    for arg in env["arguments"]
                )


def test_unavailable_collector_preserves_delivery_and_replay(held_port: int) -> None:
    identity, sent, received, repeated, replay, message = run_host(
        outage, f"http://127.0.0.1:{held_port}"
    )
    assert (received, repeated, replay, message) == (sent, sent, identity, "job")
