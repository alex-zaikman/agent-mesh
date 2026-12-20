"""Durable agents progress across turns and broker lifetimes."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid7

import pytest
from mcp import Client

from agentmesh.bridge import Kind, MessageRef, Reason
from agentmesh.bridge.client import connect
from agentmesh.bridge.errors import RemoteFailure
from agentmesh.bridge.mcp import SEND_TOOL, WAIT_TOOL
from agentmesh.bus.errors import Rejected
from agentmesh.contract.errors import ContractError
from agentmesh.contract.protocol import WAIT_REPLY_REQUIRES_LIVE, FailureCode
from agentmesh.logs.context import bind_trace, current_delivery, current_trace_id
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import (
    NoticeKind,
    Refused,
    SpawnContract,
    StartedRuntime,
    open_mesh,
    presets,
)
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.mcpprocess import shim_parameters
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned


class TestDurable:
    async def test_replies_after_restart_match_sibling_requests_by_message_id(
        self, tmp_path: Path
    ) -> None:
        config = pinned(jetstream=True, store_dir=tmp_path)
        requester, peer = Participant(), Participant()
        trace = uuid7()
        async with open_mesh(config) as mesh:
            agent = await requester.spawn(mesh, "requester", can_talk_to=["peer"])
            await peer.spawn(mesh, "peer", can_talk_to=["requester"])
            with bind_trace(trace):
                first = await requester.send("peer", "first")
                second = await requester.send("peer", "second")
                assert [await peer.next(), await peer.next()] == ["first", "second"]
                await agent.stop()
                one, two = await peer.messages.get(), await peer.messages.get()
                for request in (two, one):
                    assert (await peer.reply(request, Kind.RESULT, "reply")).message_id
                for parent in (first.message_id, uuid7()):
                    denied = await peer.client.reply(
                        Kind.RESULT,
                        "reply",
                        parent=MessageRef(
                            message_id=parent, conversation_id=one.conversation_id
                        ),
                    )
                    assert isinstance(denied, Refused)
        continuations = {first.message_id: "first", second.message_id: "second"}
        resolved = asyncio.Queue()

        async def resume(text: str) -> None:
            incoming = current_delivery()
            resolved.put_nowait(
                (incoming.sender, continuations.pop(incoming.in_reply_to, None))
            )

        async with asyncio.timeout(HUNG_TEST_GUARD), open_mesh(config) as mesh:
            await Participant(resume).spawn(mesh, "requester")
            assert [await resolved.get() for _ in range(2)] == [
                ("peer", "second"),
                ("peer", "first"),
            ]

    @pytest.mark.parametrize("ack_wait", [3.0, 4.1], ids=["whole", "fractional"])
    async def test_offline_recipient_resumes_across_restart(
        self, tmp_path: Path, ack_wait: float
    ) -> None:
        config = pinned(jetstream=True, store_dir=tmp_path)
        settings = SidecarSettings(ack_wait=ack_wait)
        sender, worker = Participant(), Participant()
        async with open_mesh(config, settings=settings) as mesh:
            agent = await worker.spawn(mesh, "worker")
            await agent.stop()
            await sender.spawn(mesh, "sender", durable=False, can_talk_to=["worker"])
            await sender.send("worker", "offline")
        async with open_mesh(config, settings=settings) as mesh:
            await worker.spawn(mesh, "worker")
            assert await worker.next() == "offline"

    async def test_active_wait_is_refused_and_self_request_runs_later(self) -> None:
        outcome = asyncio.Queue()

        async def handle(text: str) -> None:
            if text == "first":
                try:
                    await worker.client.wait(60)
                except RemoteFailure as error:
                    outcome.put_nowait(error.code)
                await worker.delegate(current_delivery(), "worker", "second")

        worker = Participant(handle)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True)) as mesh,
        ):
            await worker.spawn(mesh, "worker", can_talk_to=["worker"])
            await worker.send(
                "worker", "first", delegates={"worker": presets.notification()}
            )
            assert await outcome.get() == FailureCode.INVALID_REQUEST
            assert await worker.next() == "first"
            assert await worker.next() == "second"

    @pytest.mark.parametrize("size", [2, 3])
    async def test_circular_requests_finish_as_distinct_turns(self, size: int) -> None:
        barrier = asyncio.Barrier(size)
        names = [f"node{i}" for i in range(size)]
        requests = {}
        replies = asyncio.Queue()

        def member(name: str, peer: str) -> Participant:
            async def handle(text: str) -> None:
                incoming = current_delivery()
                assert incoming is not None
                if text == "start":
                    await barrier.wait()
                    requests[name] = await worker.delegate(incoming, peer, "request")
                    await barrier.wait()
                elif text == "request":
                    await worker.reply(incoming, Kind.RESULT, "reply")
                else:
                    replies.put_nowait((name, incoming))

            worker = Participant(handle)
            return worker

        workers = [member(name, names[(i + 1) % size]) for i, name in enumerate(names)]
        settings = SidecarSettings(inbox_capacity=1, max_deliver=1)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True), settings=settings) as mesh,
        ):
            for name, worker in zip(names, workers, strict=True):
                await worker.spawn(mesh, name, can_talk_to=names)
            await asyncio.gather(
                *(
                    worker.send(
                        name, "start", delegates={name: presets.request_reply()}
                    )
                    for name, worker in zip(names, workers, strict=True)
                )
            )
            results = dict([await replies.get() for _ in workers])
            assert results.keys() == requests.keys() == set(names)
            for name, reply in results.items():
                assert reply.in_reply_to == requests[name].message_id
                assert reply.delivery_attempt == 1

    async def test_attempts_keep_identity_then_exhaust_and_allow_later_work(
        self,
    ) -> None:
        attempts = asyncio.Queue()

        async def fail(text: str) -> None:
            if text == "retry":
                attempts.put_nowait((current_delivery(), current_trace_id()))
                raise RuntimeError("interrupted after effect")

        worker = Participant(fail)
        settings = SidecarSettings(max_deliver=2, retry_delays=(0.02,))
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True), settings=settings) as mesh,
        ):
            await worker.spawn(mesh, "worker", can_talk_to=["worker"])
            receipt = await worker.send("worker", "retry")
            for attempt in [1, 2]:
                context, trace = await attempts.get()
                assert context.message_id == receipt.message_id
                assert trace == receipt.trace_id
                assert context.delivery_attempt == attempt
            events = [(await worker.notices.get()).notice for _ in range(3)]
            assert [e.kind for e in events] == [
                NoticeKind.TURN_FAILED,
                NoticeKind.TURN_FAILED,
                NoticeKind.EXHAUSTED,
            ]
            assert events[-1].envelope_id == receipt.message_id
            await worker.send("worker", "next")
            assert [await worker.next() for _ in range(3)] == ["retry", "retry", "next"]

    async def test_a_slow_pool_worker_keeps_its_job_and_private_inbox(
        self, broker_relay: BrokerRelay
    ) -> None:
        entered, release = asyncio.Event(), asyncio.Event()

        async def handle(text: str) -> None:
            if text == "slow":
                entered.set()
                await release.wait()

        slow, other, source = Participant(handle), Participant(), Participant()
        settings = SidecarSettings(ack_wait=0.3, durable_roots=("agent", "jobs"))
        pool = {"queue_group": "workers", "listen_to": ["jobs.run"]}
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True), settings=settings) as mesh,
        ):
            await slow.spawn(mesh, "one", **pool)
            await source.spawn(mesh, "sender", can_talk_to=["jobs.run", "one"])
            await source.send("jobs.run", "slow")
            await entered.wait()
            await other.spawn(mesh, "two", **pool)
            with pytest.raises(Rejected, match="filter"):
                await Participant().spawn(
                    mesh, "three", queue_group="workers", listen_to=["jobs.other"]
                )
            await source.send("one", "private")
            for _ in range(9):
                await broker_relay.progress.get()
            await source.send("jobs.run", "next")
            assert await other.next() == "next"
            release.set()
            assert [await slow.next(), await slow.next()] == ["slow", "private"]

    async def test_mcp_cannot_wait_on_a_busy_turn_but_can_answer_it(self) -> None:
        release = asyncio.Event()
        replies = asyncio.Queue()

        async def handler(text: str) -> None:
            if text == "busy":
                await release.wait()
            else:
                replies.put_nowait(current_delivery())

        worker = Participant(handler)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True)) as mesh,
        ):
            await worker.spawn(mesh, "worker", can_talk_to=["worker"])
            receipt = await worker.send(
                "worker", "busy", delegates={"worker": presets.notification()}
            )
            parent = await worker.messages.get()
            assert await worker.next() == "busy"
            async with Client(shim_parameters(worker.path)) as shim:
                result = await shim.call_tool(WAIT_TOOL, {"timeout": 60})
                assert result.is_error and "idle" in result.content[0].text
                sent = await shim.call_tool(
                    SEND_TOOL,
                    {
                        "action": {"delegate_to": "worker"},
                        "payload": '"later"',
                        "in_reply_to": str(receipt.message_id),
                        "conversation_id": str(parent.conversation_id),
                    },
                )
                assert not sent.is_error
                release.set()
                assert (await replies.get()).in_reply_to == receipt.message_id

    async def test_uncovered_topic_delivers_granted_work_to_core_listeners(
        self,
    ) -> None:
        source, listener = Participant(), Participant()
        async with open_mesh(pinned(jetstream=True)) as mesh:
            with pytest.raises(ContractError, match="durable_roots"):
                await listener.spawn(mesh, "reader", listen_to=["news.local"])
            await listener.spawn(
                mesh, "reader", durable=False, listen_to=["news.local"]
            )
            await source.spawn(mesh, "source", can_talk_to=["source", "news.local"])
            await source.send("source", "no grant")
            denied = await source.delegate(
                await source.messages.get(), "news.local", "denied"
            )
            assert denied.code == Reason.GRANT
            root = await source.send(
                "source", "publish", delegates={"source": presets.notification()}
            )
            await source.delegate(await source.messages.get(), "news.local", "granted")
            await source.send("news.local", "announcement")
            assert [await listener.next(), await listener.next()] == [
                "granted",
                "announcement",
            ]
            assert (await listener.messages.get()).task_id == root.task_id

    async def test_startup_cannot_wait_for_work_that_requires_a_running_agent(
        self,
    ) -> None:
        worker = Participant()

        @asynccontextmanager
        async def start(path: Path) -> AsyncIterator[StartedRuntime]:
            async with connect(path) as bridge:
                with pytest.raises(RemoteFailure) as error:
                    await bridge.wait(60)
                assert error.value.code == FailureCode.INVALID_REQUEST
            async with worker.start(path) as runtime:
                yield runtime

        contract = SpawnContract("worker", durable=True, can_talk_to=("worker",))
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True)) as mesh,
        ):
            handle = await mesh.spawn(contract, start)
            await mesh.start_task(
                handle, "worker", '"ready"', conversation=presets.notification()
            )
            assert await worker.next() == "ready"

    async def test_durable_agent_cannot_wait_reply(self) -> None:
        worker = Participant()

        @asynccontextmanager
        async def start(path: Path) -> AsyncIterator[StartedRuntime]:
            async with connect(path) as bridge:
                with pytest.raises(RemoteFailure) as error:
                    await bridge.wait_reply(1, uuid7())
                assert (error.value.code, error.value.detail) == (
                    FailureCode.INVALID_REQUEST,
                    WAIT_REPLY_REQUIRES_LIVE,
                )
            async with worker.start(path) as runtime:
                yield runtime

        contract = SpawnContract("worker", durable=True, can_talk_to=("worker",))
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True)) as mesh,
        ):
            handle = await mesh.spawn(contract, start)
            await mesh.start_task(
                handle, "worker", '"ready"', conversation=presets.notification()
            )
            assert await worker.next() == "ready"

    async def test_durable_retry_keeps_the_holder_grant(self, tmp_path: Path) -> None:
        grant = presets.notification()
        config = pinned(jetstream=True, store_dir=tmp_path)
        settings = SidecarSettings(ack_wait=0.5, retry_delays=(0.01,))

        async def hold(_: str) -> None:
            await asyncio.Event().wait()

        owner, worker = Participant(), Participant(hold)
        async with open_mesh(config, settings=settings) as mesh:
            await owner.spawn(mesh, "owner", can_talk_to=["worker"])
            await worker.spawn(mesh, "worker", can_talk_to=["owner"])
            await owner.send("worker", "work", delegates={"worker": grant})
            first = await worker.messages.get()
            assert first.grant == grant

        worker = Participant()
        async with open_mesh(config, settings=settings) as mesh:
            await owner.spawn(mesh, "owner", can_talk_to=["worker"])
            await worker.spawn(mesh, "worker", can_talk_to=["owner"])
            retry = await worker.messages.get()
            assert (retry.message_id, retry.delivery_attempt, retry.grant) == (
                first.message_id,
                2,
                grant,
            )
