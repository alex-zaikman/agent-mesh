"""Enforce conversation identity and budgets at real mesh boundaries."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from uuid import uuid7

import pytest
from pydantic import ValidationError

from agentmesh.bridge import (
    CustomKind,
    Kind,
    Reason,
    SendReceipt,
    Status,
    current_delivery,
)
from agentmesh.bridge.client import connect
from agentmesh.contract.conversation import Action
from agentmesh.logs.context import bind_trace
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import (
    Budget,
    Conversation,
    LifecycleError,
    Mesh,
    MeshClosed,
    NoticeKind,
    Received,
    Role,
    open_mesh,
    presets,
)
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned


class TestConversations:
    async def test_reply_rechecks_the_current_route_even_on_replay(
        self, mesh: Mesh
    ) -> None:
        author, worker = Participant(), Participant()
        await author.spawn(mesh, "author", durable=False, can_talk_to=["worker"])
        handle = await worker.spawn(
            mesh, "worker", durable=False, can_talk_to=["author"]
        )
        await author.send("worker", "draft")
        parent = await worker.messages.get()
        operation = uuid7()
        result = await worker.reply(parent, Kind.RESULT, "done", operation_id=operation)
        assert (await author.messages.get()).message_id == result.message_id

        await handle.stop()
        await worker.spawn(mesh, "worker", durable=False)
        replay = await worker.reply(parent, Kind.RESULT, "done", operation_id=operation)
        assert replay.code == Reason.PERMISSION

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
            assert parent.kind is Kind.REQUEST
            assert parent.actions[0].kind is Kind.QUESTION
            assert parent.actions == tuple(
                Action(kind=k, target="agent.author")
                for k in ("question", "update", "result")
            )
            operation = uuid7()
            first = await b.reply(
                parent, Kind.UPDATE, "checking", operation_id=operation
            )
            trace = uuid7()
            with bind_trace(trace):
                replay = await b.reply(
                    parent, Kind.UPDATE, "checking", operation_id=operation
                )
            assert replay == first
            assert (
                await b.reply(parent, Kind.UPDATE, "other", operation_id=operation)
            ).code == Reason.CONFLICT
            await b.reply(parent, Kind.UPDATE, "working")
            await b.reply(parent, Kind.QUESTION, "which?")
            assert (await b.reply(parent, Kind.UPDATE, "more")).code == Reason.WAITING
            updates = [await a.messages.get() for _ in range(3)]
            assert [(m.kind, m.hops) for m in updates] == [
                ("update", 1),
                ("update", 2),
                ("question", 3),
            ]
            await a.reply(updates[-1], Kind.ANSWER, "second")
            answer = await b.messages.get()
            replay = await b.reply(
                parent, Kind.UPDATE, "checking", operation_id=operation
            )
            assert (replay.message_id, replay.status, replay.actions) == (
                first.message_id,
                Status.WAITING,
                (),
            )
            stale = await b.reply(parent, Kind.RESULT, "stale")
            assert (stale.code, stale.actions) == (Reason.UNKNOWN, ())
            await b.reply(answer, Kind.RESULT, "done")
            result = await a.messages.get()
            assert (result.status, result.hops, result.actions) == (
                Status.CLOSED,
                5,
                (),
            )
            assert (
                await a.reply(result, CustomKind("thanks"), "thanks")
            ).code is Reason.CLOSED
            await a.send("worker", "marker")
            assert [await b.next() for _ in range(3)] == ["work", "second", "marker"]

    async def test_holder_reads_the_stored_grant_on_the_opener(
        self, mesh: Mesh
    ) -> None:
        author, worker = Participant(), Participant()
        grant = presets.notification()
        await author.spawn(mesh, "author", durable=False, can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", durable=False, can_talk_to=["author"])
        await author.send("worker", "work", delegates={"worker": grant})
        parent = await worker.messages.get()

        assert parent.grant == grant
        assert parent.actions == tuple(
            Action(kind=k, target="agent.author")
            for k in ("question", "update", "result")
        )

    async def test_requester_reads_no_grant_unless_the_task_granted_them(
        self, mesh: Mesh
    ) -> None:
        author, worker = Participant(), Participant()
        await author.spawn(mesh, "author", durable=False, can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", durable=False, can_talk_to=["author"])
        await author.send(
            "worker", "work", delegates={"worker": presets.notification()}
        )
        await worker.reply(await worker.messages.get(), Kind.RESULT, "done")

        assert (await author.messages.get()).grant is None

    async def test_requester_reads_their_own_grant_on_the_reply(
        self, mesh: Mesh
    ) -> None:
        author, worker = Participant(), Participant()
        grant = presets.notification()
        await author.spawn(mesh, "author", durable=False, can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", durable=False, can_talk_to=["author"])
        await author.send(
            "worker",
            "work",
            delegates={"worker": grant, "author": grant},
        )
        await worker.reply(await worker.messages.get(), Kind.RESULT, "done")

        assert (await author.messages.get()).grant == grant

    async def test_handler_reads_the_same_grant_as_the_admitted_delivery(
        self,
    ) -> None:
        observed: asyncio.Queue[tuple[str, object]] = asyncio.Queue()
        grant = presets.notification()

        def observe(recipient: str, message: Received) -> None:
            observed.put_nowait((recipient, message.grant))

        author, worker = Participant(), Participant()
        async with open_mesh(pinned(), on_message=observe) as mesh:
            await author.spawn(mesh, "author", durable=False, can_talk_to=["worker"])
            await worker.spawn(mesh, "worker", durable=False, can_talk_to=["author"])
            await author.send("worker", "work", delegates={"worker": grant})
            delivery = await worker.messages.get()
            recipient, admitted = await observed.get()

        assert (recipient, admitted, delivery.grant) == ("worker", grant, grant)

    async def test_fanout_listeners_each_read_their_own_grant(self, mesh: Mesh) -> None:
        sender = Participant()
        left, right = Participant(), Participant()
        held = {
            "one": presets.notification(),
            "two": presets.request_reply(),
        }
        await sender.spawn(mesh, "owner", durable=False, can_talk_to=["news.*"])
        await left.spawn(mesh, "one", durable=False, listen_to=["news.*"])
        await right.spawn(mesh, "two", durable=False, listen_to=["news.*"])
        await sender.send("news.all", "hello", delegates=held)

        assert (await left.messages.get()).grant == held["one"]
        assert (await right.messages.get()).grant == held["two"]

    async def test_a_grant_does_not_widen_who_the_holder_may_talk_to(
        self, mesh: Mesh
    ) -> None:
        a, b, c = Participant(), Participant(), Participant()
        await a.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        await b.spawn(mesh, "worker", durable=False, can_talk_to=["owner"])
        await c.spawn(mesh, "stranger", durable=False)
        await a.send("worker", "work", delegates={"worker": presets.notification()})

        refused = await b.delegate(await b.messages.get(), "stranger", "leak")

        assert refused.code == Reason.PERMISSION

    async def test_only_assigned_worker_can_approve_on_shared_trace(
        self, mesh: Mesh
    ) -> None:
        a, b, c = Participant(), Participant(), Participant()
        await a.spawn(mesh, "owner", durable=False, can_talk_to=["worker", "owner"])
        for worker, name in ((b, "worker"), (c, "stranger")):
            await worker.spawn(mesh, name, durable=False, can_talk_to=["owner"])
        submit = CustomKind("submit")
        approve = CustomKind("approve")
        reject = CustomKind("reject")
        approval = Conversation(
            name="approval",
            start=submit,
            rules={submit: {Role.RESPONDER: [approve, reject]}},
            end=[approve, reject],
        )
        trace = uuid7()
        assert (
            await a.send("owner", "unsafe", conversation=approval)
        ).code == Reason.SELF
        await a.send("owner", "reminder", conversation=presets.notification())
        assert (await a.messages.get()).status == Status.CLOSED
        with bind_trace(trace):
            await a.send("worker", "changes", conversation=approval)
            parent = await b.messages.get()
            attempt = await c.reply(parent, approve, "forged")
        assert (attempt.code, attempt.actions, attempt.task_id) == (
            Reason.UNKNOWN,
            (),
            None,
        )
        assert (await b.delegate(parent, "owner", "no")).code == Reason.GRANT
        denied = await b.reply(parent, Kind.RESULT, "unknown")
        assert denied.actions == parent.actions
        await b.reply(parent, approve, "ok")
        assert (await a.messages.get()).kind == approve

    async def test_conflicting_decisions_have_one_winner(self, mesh: Mesh) -> None:
        a, b = Participant(), Participant()
        await a.spawn(mesh, "author", durable=False, can_talk_to=["worker"])
        await b.spawn(mesh, "worker", durable=False, can_talk_to=["author"])
        await a.send("worker", "draft", conversation=presets.review())
        await b.reply(await b.messages.get(), Kind.RESULT, "result")
        parent = await a.messages.get()
        async with connect(a.path) as other:
            results = await asyncio.gather(
                a.reply(parent, Kind.ACCEPT, "accepted"),
                other.reply(Kind.REVISION, '"again"', parent=parent),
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
        opened = await a.send(route, "draft", conversation=presets.review())
        original = await b.messages.get()
        await b.reply(original, Kind.RESULT, "initial")
        draft = await a.messages.get()
        await first.stop()
        await c.spawn(mesh, "two", **options)
        for _ in range(2):
            assert draft.actions == (
                Action(kind="accept", target=route),
                Action(kind="revision", target=route),
            )
            await a.reply(draft, Kind.REVISION, "again")
            revision = await c.messages.get()
            assert revision.conversation_id == draft.conversation_id
            await c.reply(revision, Kind.RESULT, "new")
            draft = await a.messages.get()
        assert draft.actions == (Action(kind="accept", target=route),)
        assert (await a.reply(draft, Kind.REVISION, "again")).code == Reason.KIND
        await a.reply(draft, Kind.ACCEPT, "done")
        assert (await c.messages.get()).status == Status.CLOSED

        await b.spawn(mesh, "one", **options)
        refused = await b.reply(original, Kind.RESULT, "late")
        assert refused.code == Reason.UNKNOWN
        assert refused.trace_id != opened.trace_id

    async def test_invalid_delegate_is_rejected_before_opening_work(
        self, mesh: Mesh
    ) -> None:
        author, worker = Participant(), Participant()
        await author.spawn(mesh, "author", durable=False, can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", durable=False)
        operation = uuid7()
        with pytest.raises(ValidationError) as caught:
            await author.send(
                "worker",
                "invalid",
                operation_id=operation,
                delegates={"agent.worker": presets.notification()},
            )
        assert caught.value.errors()[0]["loc"] == ("delegates", "agent.worker", "[key]")
        await author.send("worker", "valid", operation_id=operation)
        assert await worker.next() == "valid"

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
        await b.delegate(parent, "worker", "later")
        child = await b.messages.get()
        assert (child.hops, child.task_id, child.in_reply_to, child.grant) == (
            1,
            root.task_id,
            parent.message_id,
            presets.notification(),
        )
        assert child.conversation_id != parent.conversation_id
        assert (
            await b.delegate(parent, "agent.worker", "again")
        ).code == Reason.CONFLICT
        assert (await b.reply(parent, Kind.RESULT, "thanks")).code == Reason.CLOSED
        assert (await b.delegate(child, "worker", "again")).code == Reason.HOPS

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

    async def test_mesh_defaults_survive_partial_task_overrides(self) -> None:
        owner, worker = Participant(), Participant()
        async with open_mesh(
            pinned(),
            default_conversation=presets.request_reply(),
            budget=Budget(hops=1, turns=1),
            ceiling=Budget(turns=3),
        ) as mesh:
            await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
            await worker.spawn(mesh, "worker", durable=False, can_talk_to=["owner"])
            with pytest.raises(ValueError, match="turns"):
                await owner.send("worker", "oversized", budget=Budget(turns=4))
            await owner.send("worker", "default")
            last = await worker.messages.get()
            assert (last.status, last.actions) == (Status.EXHAUSTED, ())
            notice = worker.notices.get_nowait().notice
            assert (notice.task_id, notice.reason, notice.used, notice.limit) == (
                last.task_id,
                Reason.TURNS,
                1,
                1,
            )

            await owner.send("worker", "override", budget=Budget(turns=2))
            request = await worker.messages.get()
            assert request.actions == (Action(kind=Kind.RESULT, target="agent.owner"),)
            await worker.reply(request, Kind.RESULT, "done")
            assert (await owner.messages.get()).status == Status.CLOSED
            await owner.send(
                "worker",
                "review",
                conversation=presets.review(),
                budget=Budget(turns=3),
            )
            await worker.reply(await worker.messages.get(), Kind.RESULT, "draft")
            draft = await owner.messages.get()
            assert (draft.status, draft.actions) == (Status.EXHAUSTED, ())
            notice = owner.notices.get_nowait().notice
            assert (notice.task_id, notice.reason, notice.used, notice.limit) == (
                draft.task_id,
                Reason.HOPS,
                1,
                1,
            )
            assert (await owner.reply(draft, Kind.ACCEPT, "yes")).code == Reason.HOPS

    async def test_revision_exhausts_last_permitted_result(self, mesh: Mesh) -> None:
        owner, worker = Participant(), Participant()
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", durable=False, can_talk_to=["owner"])
        review = Conversation(
            **{**presets.review().model_dump(), "limits": {Kind.RESULT: 1}}
        )
        await owner.send("worker", "review", conversation=review)
        await worker.reply(await worker.messages.get(), Kind.RESULT, "draft")
        await owner.reply(await owner.messages.get(), Kind.REVISION, "redo")
        revision = await worker.messages.get()
        assert (revision.status, revision.actions) == (Status.EXHAUSTED, ())
        notice = worker.notices.get_nowait().notice
        assert (
            notice.kind,
            notice.task_id,
            notice.reason,
            notice.used,
            notice.limit,
        ) == (NoticeKind.BUDGET_EXHAUSTED, revision.task_id, Reason.EXHAUSTED, 1, 1)
        refused = await worker.reply(revision, Kind.RESULT, "another")
        assert (refused.code, refused.actions, refused.used, refused.limit) == (
            Reason.EXHAUSTED,
            (),
            1,
            1,
        )
        await worker.send("owner", "marker", conversation=presets.notification())
        assert [await owner.next(), await owner.next()] == ["draft", "marker"]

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

    @pytest.mark.parametrize(
        ("route", "replacement", "subscriptions"),
        [
            pytest.param("worker", "worker", {}, id="private"),
            pytest.param(
                "jobs.run",
                "other",
                {"listen_to": ["jobs.run"], "queue_group": "pool"},
                id="pool",
            ),
        ],
    )
    async def test_committed_result_stays_closed_on_unacknowledged_retry(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        route: str,
        replacement: str,
        subscriptions: dict[str, object],
    ) -> None:
        config = pinned(jetstream=True, store_dir=tmp_path)
        settings = SidecarSettings(
            durable_roots=("agent", "jobs"), ack_wait=0.5, retry_delays=(0.01,)
        )

        async def finish_before_ack(_: str) -> None:
            await worker.client.reply(Kind.RESULT, '"done"')
            await asyncio.Event().wait()

        owner, worker = Participant(), Participant(finish_before_ack)
        caplog.set_level(logging.INFO, logger="agentmesh.sidecar.tasks")
        async with open_mesh(config, settings=settings) as mesh:
            await owner.spawn(mesh, "owner", can_talk_to=[route])
            await worker.spawn(mesh, "worker", can_talk_to=["owner"], **subscriptions)
            await owner.send(route, "draft", budget=Budget(turns=2))
            first = await worker.messages.get()
            assert (await owner.messages.get()).status == Status.CLOSED

        worker = Participant()
        async with open_mesh(config, settings=settings) as mesh:
            await owner.spawn(mesh, "owner", can_talk_to=[route])
            await worker.spawn(
                mesh, replacement, can_talk_to=["owner"], **subscriptions
            )
            retry = await worker.messages.get()
            assert (
                retry.message_id,
                retry.conversation_id,
                retry.delivery_attempt,
                retry.status,
                retry.actions,
            ) == (first.message_id, first.conversation_id, 2, Status.CLOSED, ())
            refused = await worker.reply(retry, Kind.RESULT, "again")
            assert (refused.code, refused.actions) == (Reason.CLOSED, ())
            await worker.send("owner", "marker", conversation=presets.notification())
            assert [await owner.next(), await owner.next()] == ["done", "marker"]
        summary = [
            r
            for r in caplog.records
            if r.msg == "task summary" and r.task_id == str(first.task_id)
        ][-1]
        assert (summary.turns, summary.retries, summary.sends) == (2, 1, 2)

    async def test_only_independent_failure_retries_a_refused_reply(self) -> None:
        attempts = asyncio.Queue()

        async def handle(text: str) -> None:
            delivery = current_delivery()
            assert delivery is not None
            refusal = await worker.client.reply(Kind.RESULT, '"extra"')
            attempts.put_nowait(
                (delivery.message_id, delivery.delivery_attempt, refusal.code)
            )
            if text == "fail" and delivery.delivery_attempt == 1:
                raise RuntimeError("independent failure")

        owner, worker = Participant(), Participant(handle)
        settings = SidecarSettings(retry_delays=(0.01,))
        async with open_mesh(pinned(jetstream=True), settings=settings) as mesh:
            await owner.spawn(mesh, "owner", can_talk_to=["worker"])
            await worker.spawn(mesh, "worker", can_talk_to=["owner"])
            for text, expected in (("normal", [1]), ("fail", [1, 2]), ("marker", [1])):
                sent = await owner.send(
                    "worker", text, conversation=presets.notification()
                )
                assert [await attempts.get() for _ in expected] == [
                    (sent.message_id, attempt, Reason.CLOSED) for attempt in expected
                ]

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
                await b.client.reply(Kind.UPDATE, '"checking"', operation_id=progress)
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
            recovered = await b.reply(
                retry, Kind.UPDATE, "checking", operation_id=progress
            )
            assert (recovered.message_id, recovered.actions) == (
                update.message_id,
                retry.actions,
            )
            await b.reply(retry, Kind.RESULT, "ok")
            final = await a.messages.get()
            assert (final.kind, final.hops, final.status) == (
                "result",
                2,
                Status.CLOSED,
            )
            assert (
                await a.reply(final, CustomKind("thanks"), "thanks")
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
