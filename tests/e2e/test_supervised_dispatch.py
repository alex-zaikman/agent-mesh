"""The supervised sidecar dispatches one broker delivery to one consumer."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path

import pytest
from pydantic import RootModel

from agentmesh.bridge import current_delivery
from agentmesh.bridge.client import connect
from agentmesh.contract.envelope import Envelope, encode_envelope
from agentmesh.contract.protocol import Delivery
from agentmesh.contract.spawn import SpawnContract
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.runtimes.subprocess import SubprocessRuntime
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.generation import StartedRuntime
from agentmesh.sidecar.notices import Notice, NoticeKind
from agentmesh.spawner import presets
from tests.toolkit.children import agent_program
from tests.toolkit.messages import an_envelope
from tests.toolkit.processes import guard_process_test
from tests.toolkit.sidecars import Sidecars, socket_path, wire_peer
from tests.toolkit.supervision import HeldTurns, Work, launch, work

TOPIC = "events.ready"
AGENT = SpawnContract("worker", listen_to=(TOPIC,), can_talk_to=("teammate",))
TEAMMATE = SpawnContract("teammate", can_talk_to=("worker",))


class TestSupervisedDispatch:
    @guard_process_test
    async def test_ordered_ingress_rejects_invalid_and_mismatched_envelopes(
        self, sidecars: Sidecars
    ) -> None:
        runner = HeldTurns()
        observer = await sidecars.observer(publish=(AGENT.subject,))
        with socket_path() as path:
            async with (
                sidecars.supervise(AGENT, path, launch(runner.runtime)),
                observer as broker,
            ):
                await broker.publish(AGENT.subject, b"invalid")
                mismatch = an_envelope(target=TEAMMATE.subject, payload="wrong target")
                await broker.publish(AGENT.subject, encode_envelope(mismatch))
                await sidecars.publish(work(AGENT.subject, "valid"))

                assert await runner.finish(1) == ["valid"]

    @pytest.mark.parametrize("capacity", [1, 3])
    @guard_process_test
    async def test_overflow_keeps_connection_order_across_subjects_and_recovers_capacity(
        self, sidecars: Sidecars, monkeypatch: pytest.MonkeyPatch, capacity: int
    ) -> None:
        monkeypatch.setenv(SidecarSettings.env_var("inbox_capacity"), str(capacity))
        runner = HeldTurns()
        notices: asyncio.Queue[Notice] = asyncio.Queue()
        admitted = [
            work(AGENT.subject if i % 2 else TOPIC, str(i)) for i in range(capacity)
        ]
        refused = work(TOPIC, "refused")
        observer = await sidecars.observer(publish=(TOPIC, AGENT.subject))
        with socket_path() as path:
            async with (
                sidecars.supervise(
                    AGENT, path, launch(runner.runtime), on_notice=notices.put_nowait
                ),
                observer,
            ):
                await sidecars.publish(work(AGENT.subject, "active"))
                assert await runner.started.get() == "active"

                await sidecars.publish(*admitted, refused)
                assert await notices.get() == Notice(NoticeKind.OVERFLOW, refused.id)
                assert runner.started.empty()

                runner.release.release()
                assert await runner.finish(capacity) == [
                    str(i) for i in range(capacity)
                ]
                await sidecars.publish(work(TOPIC, "later"))
                assert await runner.finish(1) == ["later"]
                assert runner.max_active == 1

    @guard_process_test
    async def test_overlapping_broker_copies_wake_once(
        self, sidecars: Sidecars
    ) -> None:
        contract = SpawnContract("worker", listen_to=(TOPIC, "events.*"))
        runner = HeldTurns()
        observer = await sidecars.observer(publish=(TOPIC, contract.subject))
        with socket_path() as path:
            async with (
                sidecars.supervise(contract, path, launch(runner.runtime)),
                observer,
            ):
                await sidecars.publish(
                    work(TOPIC, "overlap"), work(contract.subject, "marker")
                )
                assert await runner.finish(2) == ["overlap", "marker"]

    @guard_process_test
    async def test_a_reply_continues_its_turn_and_followup_waits_for_completion(
        self, sidecars: Sidecars
    ) -> None:
        results: asyncio.Queue[Envelope | None] = asyncio.Queue()
        release = asyncio.Event()

        async def handle(path: Path, message: RootModel[str]) -> None:
            async with wire_peer(path) as bridge:
                await bridge.start_wait()
                async with connect(path) as sender:
                    parent = current_delivery()
                    await sender.send(
                        TEAMMATE.name,
                        message.root,
                        kind="question",
                        in_reply_to=parent.message_id,
                        conversation_id=parent.conversation_id,
                    )
                response = await bridge.reply()
                assert isinstance(response, Delivery)
                results.put_nowait(response.message)
                await release.wait()

        @asynccontextmanager
        async def factory(path: Path) -> AsyncGenerator[StartedRuntime]:
            runtime = InProcessRuntime(RootModel[str], partial(handle, path))
            async with runtime:
                yield StartedRuntime(runtime)

        with socket_path() as path:
            async with (
                sidecars.supervise(AGENT, path, factory),
                sidecars.serve(TEAMMATE) as teammate_path,
                connect(teammate_path) as teammate,
            ):
                first = await sidecars.tasks.start_task(
                    TEAMMATE.name,
                    AGENT.name,
                    work(AGENT.subject, "first").payload,
                    conversation=presets.collaboration(),
                )
                question = await teammate.wait()
                assert (
                    question.sender,
                    question.target,
                    question.payload,
                    question.hops,
                    question.correlation_id,
                    question.in_reply_to,
                ) == (
                    AGENT.name,
                    TEAMMATE.subject,
                    "first",
                    1,
                    first.correlation_id,
                    first.message_id,
                )
                reply_id = await teammate.send(
                    AGENT.name,
                    "reply",
                    kind="answer",
                    in_reply_to=question.id,
                    conversation_id=question.conversation_id,
                )
                reply = await results.get()
                assert (
                    reply.id,
                    reply.sender,
                    reply.target,
                    reply.payload,
                    reply.hops,
                    reply.in_reply_to,
                    reply.correlation_id,
                ) == (
                    reply_id.message_id,
                    TEAMMATE.name,
                    AGENT.subject,
                    "reply",
                    2,
                    question.id,
                    reply_id.correlation_id,
                )
                second = await sidecars.tasks.start_task(
                    TEAMMATE.name,
                    AGENT.name,
                    work(AGENT.subject, "second").payload,
                    conversation=presets.collaboration(),
                )
                assert await teammate.wait(0) is None
                release.set()
                followup = await teammate.wait()
                assert (
                    followup.payload,
                    followup.hops,
                    followup.in_reply_to,
                    followup.correlation_id,
                ) == ("second", 1, second.message_id, second.correlation_id)

    @pytest.mark.parametrize(
        ("error", "reason"),
        [(RuntimeError, "RuntimeError"), (asyncio.CancelledError, "CancelledError")],
    )
    @guard_process_test
    async def test_failed_handler_releases_the_slot(
        self, sidecars: Sidecars, error: type[BaseException], reason: str
    ) -> None:
        notices: asyncio.Queue[Notice] = asyncio.Queue()
        handled: asyncio.Queue[str] = asyncio.Queue()

        async def handle(message: RootModel[str]) -> None:
            if message.root == "fail":
                raise error("private turn details")
            handled.put_nowait(message.root)

        failing = work(AGENT.subject, "fail")
        runtime = InProcessRuntime(RootModel[str], handle)
        observer = await sidecars.observer(publish=(AGENT.subject,))
        with socket_path() as path:
            async with (
                sidecars.supervise(
                    AGENT, path, launch(runtime), on_notice=notices.put_nowait
                ),
                observer,
            ):
                await sidecars.publish(failing, work(AGENT.subject, "recovered"))
                assert await notices.get() == Notice(
                    NoticeKind.TURN_FAILED, failing.id, reason=reason
                )
                assert await handled.get() == "recovered"

    @guard_process_test
    async def test_subprocess_receives_the_wake_payload_on_stdin(
        self, sidecars: Sidecars, tmp_path: Path
    ) -> None:
        observer = await sidecars.observer(publish=(AGENT.subject,))
        async with agent_program(tmp_path) as program, observer:
            with socket_path() as path:
                runtime = SubprocessRuntime(program.argv(), {}, 0)
                async with sidecars.supervise(AGENT, path, launch(runtime)):
                    first = Work(AGENT.subject, "child input")
                    await sidecars.publish(first)
                    assert await program.recorded() == await program.started()
                    assert [
                        invocation.stdin for invocation in program.invocations()
                    ] == [first.payload]

    @guard_process_test
    async def test_core_queue_group_and_direct_reply_route_independently(
        self, sidecars: Sidecars
    ) -> None:
        one = SpawnContract("one", listen_to=(TOPIC,), queue_group="workers")
        two = SpawnContract("two", listen_to=(TOPIC,), queue_group="workers")
        routed: asyncio.Queue[tuple[str, str]] = asyncio.Queue()

        async def handle(name: str, message: RootModel[str]) -> None:
            routed.put_nowait((name, message.root))

        first_worker = InProcessRuntime(RootModel[str], partial(handle, one.name))
        second_worker = InProcessRuntime(RootModel[str], partial(handle, two.name))
        observer = await sidecars.observer(publish=(TOPIC, one.subject, two.subject))
        with socket_path() as left, socket_path() as right:
            async with (
                sidecars.supervise(one, left, launch(first_worker)),
                sidecars.supervise(two, right, launch(second_worker)),
                observer,
            ):
                await sidecars.publish(work(TOPIC, "job"))
                winner, job = await routed.get()
                assert (winner, job) in {(one.name, "job"), (two.name, "job")}

                await sidecars.publish(
                    work(one.subject, "direct one"),
                    work(two.subject, "direct two"),
                )
                assert {await routed.get(), await routed.get()} == {
                    (one.name, "direct one"),
                    (two.name, "direct two"),
                }
