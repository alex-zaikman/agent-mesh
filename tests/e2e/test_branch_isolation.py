"""Keep reply authority local to each conversation and charge the shared task."""

from __future__ import annotations

from uuid import uuid7

import pytest

from agentmesh.bridge import Kind, MessageRef, Reason, Status
from agentmesh.contract.conversation import Action
from agentmesh.logs.context import bind_trace
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import Budget, open_mesh, presets
from tests.toolkit.conversations import assert_refused
from tests.toolkit.meshes import Participant
from tests.toolkit.servers import pinned


@pytest.mark.parametrize("durable", [False, True], ids=["core", "jetstream"])
class TestBranchIsolation:
    async def test_opposite_reviews_share_a_trace_but_not_decisions(
        self, durable: bool
    ) -> None:
        left, right = Participant(), Participant()
        rules = presets.review(max_revisions=1)
        async with open_mesh(pinned(jetstream=durable)) as mesh:
            await left.spawn(mesh, "left", durable=durable, can_talk_to=["right"])
            await right.spawn(mesh, "right", durable=durable, can_talk_to=["left"])
            with bind_trace(uuid7()):
                first = await left.send("right", "draft", conversation=rules)
                second = await right.send("left", "draft", conversation=rules)
                assert first.trace_id == second.trace_id
                assert first.task_id != second.task_id
                at_right, at_left = (
                    await right.messages.get(),
                    await left.messages.get(),
                )
                operation = uuid7()
                result = await right.reply(
                    at_right, Kind.RESULT, "review", operation_id=operation
                )
                await left.reply(at_left, Kind.RESULT, "review")
                for_left, for_right = (
                    await left.messages.get(),
                    await right.messages.get(),
                )

                mixed = MessageRef(
                    message_id=for_left.message_id,
                    conversation_id=for_right.conversation_id,
                )
                assert_refused(
                    await right.client.reply(Kind.ACCEPT, "mixed", parent=mixed),
                    Reason.UNKNOWN,
                )
                assert_refused(
                    await right.reply(at_right, Kind.ACCEPT, "own work"), Reason.WAITING
                )
                await left.reply(for_left, Kind.ACCEPT, "approved")
                closed = await right.messages.get()
                assert (closed.task_id, closed.status, closed.actions) == (
                    first.task_id,
                    Status.CLOSED,
                    (),
                )

                replay = await right.reply(
                    at_right, Kind.RESULT, "review", operation_id=operation
                )
                assert (replay.message_id, replay.status, replay.actions) == (
                    result.message_id,
                    Status.CLOSED,
                    (),
                )
                # The same sender can reuse an operation ID in a different task.
                await right.reply(
                    for_right, Kind.REVISION, "change", operation_id=operation
                )
                revision = await left.messages.get()
                assert (revision.task_id, revision.kind, revision.hops) == (
                    second.task_id,
                    Kind.REVISION,
                    2,
                )
                assert_refused(
                    await left.reply(at_left, Kind.RESULT, "stale"), Reason.UNKNOWN
                )
                await left.reply(revision, Kind.RESULT, "fixed")
                final = await right.messages.get()
                assert final.actions == (Action(kind=Kind.ACCEPT, target="agent.left"),)
                assert_refused(
                    await right.reply(final, Kind.REVISION, "again"), Reason.KIND
                )
                await right.reply(final, Kind.ACCEPT, "approved")
                assert (await left.messages.get()).status == Status.CLOSED

    async def test_fanout_branches_have_separate_depth_and_share_the_last_turn(
        self, durable: bool
    ) -> None:
        owner, left, right = Participant(), Participant(), Participant()
        route = "jobs.review"
        settings = SidecarSettings(durable_roots=("agent", "jobs"))
        async with open_mesh(pinned(jetstream=durable), settings=settings) as mesh:
            await owner.spawn(
                mesh, "owner", durable=durable, can_talk_to=[route, "left", "right"]
            )
            for worker, name in ((left, "left"), (right, "right")):
                await worker.spawn(
                    mesh,
                    name,
                    durable=durable,
                    listen_to=[route],
                    can_talk_to=["owner"],
                )
            root = await owner.send(route, "draft", budget=Budget(hops=2, turns=5))
            one, two = await left.messages.get(), await right.messages.get()
            assert one.message_id == two.message_id == root.message_id
            assert one.conversation_id != two.conversation_id
            assert_refused(
                await left.reply(two, Kind.RESULT, "wrong branch"), Reason.UNKNOWN
            )

            await left.reply(one, Kind.QUESTION, "which?")
            question = await owner.messages.get()
            await owner.reply(question, Kind.ANSWER, "first")
            answer = await left.messages.get()
            assert (answer.hops, answer.status, answer.actions) == (
                2,
                Status.EXHAUSTED,
                (),
            )
            refused = await left.reply(answer, Kind.RESULT, "too deep")
            assert_refused(refused, Reason.HOPS)
            assert (refused.used, refused.limit) == (2, 2)

            progress = await right.reply(two, Kind.UPDATE, "working")
            last = await owner.messages.get()
            assert (last.message_id, last.conversation_id, last.hops) == (
                progress.message_id,
                two.conversation_id,
                1,
            )
            assert (last.status, last.actions) == (Status.EXHAUSTED, ())
            refused = await right.reply(two, Kind.RESULT, "too many")
            assert_refused(refused, Reason.TURNS)
            assert (refused.used, refused.limit, refused.actions) == (
                5,
                5,
                (),
            )
            await right.send("owner", "marker", conversation=presets.notification())
            assert [await owner.next() for _ in range(3)] == [
                "which?",
                "working",
                "marker",
            ]

    async def test_delegation_replay_and_closure_preserve_the_parent_budget(
        self, durable: bool
    ) -> None:
        owner, lead, specialist = Participant(), Participant(), Participant()
        async with open_mesh(pinned(jetstream=durable)) as mesh:
            await owner.spawn(mesh, "owner", durable=durable, can_talk_to=["lead"])
            await lead.spawn(
                mesh, "lead", durable=durable, can_talk_to=["owner", "expert"]
            )
            await specialist.spawn(
                mesh, "expert", durable=durable, can_talk_to=["lead"]
            )
            root = await owner.send(
                "lead",
                "plan",
                budget=Budget(turns=4),
                delegates={"lead": presets.request_reply()},
            )
            parent = await lead.messages.get()
            operation = uuid7()
            delegated = await lead.delegate(
                parent, "expert", "check", operation_id=operation
            )
            child = await specialist.messages.get()
            assert (child.task_id, child.hops, child.in_reply_to) == (
                root.task_id,
                1,
                parent.message_id,
            )
            assert child.conversation_id != parent.conversation_id
            assert child.actions == (Action(kind=Kind.RESULT, target="agent.lead"),)
            assert_refused(
                await specialist.reply(child, Kind.UPDATE, "progress"), Reason.KIND
            )
            await specialist.reply(child, Kind.RESULT, "checked")
            result = await lead.messages.get()
            assert (result.conversation_id, result.status, result.hops) == (
                child.conversation_id,
                Status.CLOSED,
                2,
            )

            replay = await lead.delegate(
                parent, "expert", "check", operation_id=operation
            )
            assert replay.message_id == delegated.message_id
            assert_refused(
                await lead.delegate(parent, "agent.expert", "again"), Reason.CONFLICT
            )
            assert_refused(
                await lead.reply(result, Kind.RESULT, "wrong parent"), Reason.CLOSED
            )
            await lead.reply(parent, Kind.UPDATE, "checked")
            update = await owner.messages.get()
            assert (update.conversation_id, update.hops) == (parent.conversation_id, 1)
            denied = await lead.reply(parent, Kind.RESULT, "over budget")
            assert_refused(denied, Reason.TURNS)
            assert (denied.used, denied.limit) == (4, 4)
            await lead.send("expert", "marker", conversation=presets.notification())
            assert [await specialist.next() for _ in range(2)] == ["check", "marker"]
