"""Enforce conversation identity and budgets at real mesh boundaries."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from uuid import uuid7

import pytest

from agentmesh.bridge.client import connect
from agentmesh.contract.conversation import Action, Status
from agentmesh.contract.protocol import Reason, SendReceipt
from agentmesh.logs.context import current_delivery
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import (
    Budget,
    Conversation,
    LifecycleError,
    Mesh,
    MeshClosed,
    NoticeKind,
    open_mesh,
    presets,
)
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned


class TestConversations:
    async def test_requester_in_a_durable_pool_exhausts_attempts_without_self_review(
        self,
    ) -> None:
        requester = Participant()
        route = "jobs.run"
        settings = SidecarSettings(
            durable_roots=("agent", "jobs"), max_deliver=2, retry_delays=(0.01,)
        )
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True), settings=settings) as mesh,
        ):
            await requester.spawn(
                mesh,
                "author",
                can_talk_to=[route],
                listen_to=[route],
                queue_group="pool",
            )
            request = await requester.send(
                route, "draft", conversation=presets.review()
            )
            notice = (await requester.notices.get()).notice
            assert (notice.kind, notice.envelope_id, notice.attempt) == (
                NoticeKind.EXHAUSTED,
                request.message_id,
                settings.max_deliver,
            )
            await requester.send(route, "marker", conversation=presets.notification())
            assert await requester.next() == "marker"

    @pytest.mark.parametrize("durable", [False, True])
    async def test_default_clarifies_and_closes_without_a_courtesy_wake(
        self, durable: bool
    ) -> None:
        a, b = Participant(), Participant()
        async with open_mesh(pinned(jetstream=durable)) as mesh:
            await a.spawn(mesh, "author", durable=durable, can_talk_to=["worker"])
            await b.spawn(mesh, "worker", durable=durable, can_talk_to=["author"])
            await a.send("worker", "work")
            parent = await b.messages.get()
            assert parent.actions == tuple(
                Action(kind=k, target="agent.author")
                for k in ("question", "update", "result")
            )
            operation = uuid7()
            first = await b.respond(
                parent, "author", "checking", kind="update", operation_id=operation
            )
            trace = uuid7()
            replay = await b.respond(
                parent,
                "author",
                "checking",
                kind="update",
                operation_id=operation,
                correlation_id=trace,
            )
            assert replay == first.model_copy(update={"correlation_id": trace})
            assert (
                await b.respond(
                    parent, "author", "other", kind="update", operation_id=operation
                )
            ).code == Reason.CONFLICT
            await b.respond(parent, "author", "working", kind="update")
            await b.respond(parent, "author", "which?", kind="question")
            assert (
                await b.respond(parent, "author", "more", kind="update")
            ).code == Reason.WAITING
            updates = [await a.messages.get() for _ in range(3)]
            assert [(m.kind, m.hops) for m in updates] == [
                ("update", 1),
                ("update", 2),
                ("question", 3),
            ]
            await a.respond(updates[-1], "worker", "second", kind="answer")
            answer = await b.messages.get()
            assert (
                await b.respond(parent, "author", "stale", kind="result")
            ).code == Reason.UNKNOWN
            await b.respond(answer, "author", "done", kind="result")
            result = await a.messages.get()
            assert (result.status, result.hops, result.actions) == (
                Status.CLOSED,
                5,
                (),
            )
            assert (
                await a.respond(result, "worker", "thanks", kind="thanks")
            ).code == Reason.CLOSED
            await a.send("worker", "marker")
            assert [await b.next() for _ in range(3)] == ["work", "second", "marker"]

    async def test_only_assigned_worker_can_approve_on_shared_trace(
        self, mesh: Mesh
    ) -> None:
        a, b, c = Participant(), Participant(), Participant()
        await a.spawn(mesh, "owner", durable=False, can_talk_to=["worker", "owner"])
        for worker, name in ((b, "worker"), (c, "stranger")):
            await worker.spawn(mesh, name, durable=False, can_talk_to=["owner"])
        approval = Conversation(
            name="approval",
            start="submit",
            rules={"submit": {"responder": ["approve", "reject"]}},
            end=["approve", "reject"],
        )
        trace = uuid7()
        assert (
            await a.send("owner", "unsafe", conversation=approval)
        ).code == Reason.SELF
        await a.send("owner", "reminder", conversation=presets.notification())
        assert (await a.messages.get()).status == Status.CLOSED
        await a.send("worker", "changes", conversation=approval, correlation_id=trace)
        parent = await b.messages.get()
        attempt = await c.respond(
            parent, "owner", "forged", kind="approve", correlation_id=trace
        )
        assert (attempt.code, attempt.actions, attempt.task_id) == (
            Reason.UNKNOWN,
            (),
            None,
        )
        assert (
            await b.respond(parent, "owner", "no", child=True)
        ).code == Reason.PERMISSION
        denied = await b.respond(parent, "owner", "unknown", kind="result")
        assert denied.actions == parent.actions
        await b.respond(parent, "owner", "ok", kind="approve")
        assert (await a.messages.get()).kind == "approve"

    async def test_conflicting_decisions_have_one_winner(self, mesh: Mesh) -> None:
        a, b = Participant(), Participant()
        await a.spawn(mesh, "author", durable=False, can_talk_to=["worker"])
        await b.spawn(mesh, "worker", durable=False, can_talk_to=["author"])
        await a.send("worker", "draft", conversation=presets.review())
        await b.respond(await b.messages.get(), "author", "result", kind="result")
        parent = await a.messages.get()
        async with connect(a.path) as other:
            results = await asyncio.gather(
                a.respond(parent, "worker", "accepted", kind="accept"),
                other.send(
                    "worker",
                    '"again"',
                    kind="revision",
                    in_reply_to=parent.message_id,
                    conversation_id=parent.conversation_id,
                ),
            )
        assert sorted(type(r).__name__ for r in results) == ["Refused", "SendReceipt"]
        accepted = next(r for r in results if isinstance(r, SendReceipt))
        assert (await b.messages.get()).message_id == accepted.message_id

    async def test_group_replacement_uses_original_route_and_finite_revisions(
        self, mesh: Mesh
    ) -> None:
        a, b, c = Participant(), Participant(), Participant()
        route = "jobs.check"
        await a.spawn(mesh, "owner", durable=False, can_talk_to=[route])
        options = {
            "durable": False,
            "can_talk_to": ["owner"],
            "listen_to": [route],
            "queue_group": "pool",
        }
        first = await b.spawn(mesh, "one", **options)
        await a.send(route, "draft", conversation=presets.review())
        await b.respond(await b.messages.get(), "owner", "initial", kind="result")
        draft = await a.messages.get()
        await first.stop()
        await c.spawn(mesh, "two", **options)
        for _ in range(2):
            assert draft.actions == (
                Action(kind="accept", target=route),
                Action(kind="revision", target=route),
            )
            await a.respond(draft, route, "again", kind="revision")
            revision = await c.messages.get()
            assert revision.conversation_id == draft.conversation_id
            await c.respond(revision, "owner", "new", kind="result")
            draft = await a.messages.get()
        assert draft.actions == (Action(kind="accept", target=route),)
        assert (
            await a.respond(draft, route, "again", kind="revision")
        ).code == Reason.KIND
        await a.respond(draft, route, "done", kind="accept")
        assert (await c.messages.get()).status == Status.CLOSED

    async def test_child_inherits_limits_and_does_not_reopen_parent(
        self, mesh: Mesh
    ) -> None:
        a, b = Participant(), Participant()
        await a.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        await b.spawn(mesh, "worker", durable=False, can_talk_to=["owner", "worker"])
        root = await a.send(
            "worker",
            "notice",
            conversation=presets.notification(),
            delegates={"worker": presets.notification()},
            budget=Budget(hops=1),
        )
        parent = await b.messages.get()
        await b.respond(parent, "worker", "later", child=True)
        child = await b.messages.get()
        assert (child.hops, child.task_id, child.in_reply_to) == (
            1,
            root.task_id,
            parent.message_id,
        )
        assert child.conversation_id != parent.conversation_id
        assert (
            await b.respond(parent, "agent.worker", "again", child=True)
        ).code == Reason.CONFLICT
        assert (
            await b.respond(parent, "owner", "thanks", kind="result")
        ).code == Reason.CLOSED
        assert (
            await b.respond(child, "worker", "again", child=True)
        ).code == Reason.HOPS

    async def test_fanout_competes_for_one_turn_and_other_tasks_continue(
        self, mesh: Mesh
    ) -> None:
        sender = Participant()
        await sender.spawn(mesh, "owner", durable=False, can_talk_to=["news.*"])
        outputs = asyncio.Queue()
        left, right = Participant(outputs.put), Participant(outputs.put)
        left.notices = right.notices
        for listener, name in ((left, "one"), (right, "two")):
            await listener.spawn(mesh, name, durable=False, listen_to=["news.*"])
        first = await sender.send("news.all", "one", budget=Budget(turns=1))
        await sender.send("news.all", "both")
        assert [await outputs.get() for _ in range(3)] == ["one", "both", "both"]
        notice = (await left.notices.get()).notice
        assert (
            notice.kind,
            notice.task_id,
            notice.reason,
            notice.used,
            notice.limit,
        ) == (NoticeKind.BUDGET_EXHAUSTED, first.task_id, Reason.TURNS, 1, 1)

    async def test_only_live_host_handles_can_open_work(self, mesh: Mesh) -> None:
        attempts = asyncio.Queue()

        async def handle(_: str) -> None:
            with pytest.raises(LifecycleError):
                await mesh.start_task(agent, "worker", "another")
            attempts.put_nowait(True)

        worker = Participant(handle)
        agent = await worker.spawn(
            mesh, "worker", durable=False, can_talk_to=["worker"]
        )
        await worker.send("worker", "first")
        assert await attempts.get()
        await agent.stop()
        await worker.spawn(mesh, "worker", durable=False, can_talk_to=["worker"])
        with pytest.raises(MeshClosed):
            await mesh.start_task(agent, "worker", "another")
        with pytest.raises(ValueError, match="ceiling"):
            await worker.send("worker", "oversized", budget=Budget(turns=257))

    async def test_progress_survives_restart_and_reuses_admission(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        config = pinned(jetstream=True, store_dir=tmp_path)
        settings = SidecarSettings(ack_wait=0.5, retry_delays=(0.01,))
        updated = asyncio.Event()
        operation, progress = uuid7(), uuid7()
        receipts = asyncio.Queue()

        async def handle(text: str) -> None:
            receipts.put_nowait(
                await b.respond(
                    current_delivery(),
                    "author",
                    "checking",
                    kind="update",
                    operation_id=progress,
                )
            )
            updated.set()
            await asyncio.Event().wait()

        a, b = Participant(), Participant(handle)
        caplog.set_level(logging.INFO, logger="agentmesh.sidecar.tasks")
        async with open_mesh(config, settings=settings) as mesh:
            await a.spawn(mesh, "author", can_talk_to=["worker"])
            await b.spawn(mesh, "worker", can_talk_to=["author"])
            root = await a.send(
                "worker",
                "private input",
                operation_id=operation,
                budget=Budget(turns=3),
            )
            await updated.wait()
            first = await b.messages.get()
            update = await receipts.get()
            assert (await a.messages.get()).message_id == update.message_id
        b = Participant()
        async with open_mesh(config, settings=settings) as mesh:
            await a.spawn(mesh, "author", can_talk_to=["worker"])
            await b.spawn(mesh, "worker", can_talk_to=["author"])
            replay = await a.send(
                "worker",
                "private input",
                operation_id=operation,
                budget=Budget(turns=3),
            )
            assert replay.message_id == root.message_id
            retry = await b.messages.get()
            assert (
                retry.delivery_attempt,
                retry.message_id,
                retry.conversation_id,
            ) == (2, first.message_id, first.conversation_id)
            assert Action(kind="result", target="agent.author") in retry.actions
            recovered = await b.respond(
                retry, "author", "checking", kind="update", operation_id=progress
            )
            assert (recovered.message_id, recovered.actions) == (
                update.message_id,
                retry.actions,
            )
            await b.respond(retry, "author", "ok", kind="result")
            final = await a.messages.get()
            assert (final.kind, final.hops, final.status) == (
                "result",
                2,
                Status.CLOSED,
            )
            assert (
                await a.respond(final, "worker", "thanks", kind="thanks")
            ).code == Reason.CLOSED
        summary = [r for r in caplog.records if r.msg == "task summary"][-1]
        assert (
            summary.turns,
            summary.remaining,
            summary.retries,
            summary.wakes,
            summary.sends,
            summary.refusals,
        ) == (3, 0, 1, 4, 3, {"closed": 1})
        assert "private input" not in str([vars(r) for r in caplog.records])
