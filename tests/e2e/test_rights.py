"""Compete for task-scoped rights over independent guard connections."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from uuid import UUID, uuid7

import pytest

from tachles.broker.server import RunningServer
from tachles.contract import presets
from tachles.contract.approval import Proposal, Verdict
from tachles.contract.conversation import Kind
from tachles.contract.protocol import Delegation, Reason, Sent
from tachles.contract.remote import Assignment, Grant, Result
from tachles.contract.spawn import SpawnContract
from tachles.sidecar.rights import Consumed
from tachles.sidecar.state import Reserved
from tachles.spawner.approvals import Approvals
from tachles.steering.chat import Decision
from tests.toolkit.chat import LocalChat
from tests.toolkit.conversations import SOURCE, WORKER, assert_refused, opening, reply
from tests.toolkit.history import (
    creation,
    gated_guard,
    guards,
    remote_turn,
    transfer,
    worker_authority,
)
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream


class TestRights:
    @pytest.mark.parametrize(
        ("transition", "winner_live"),
        [(asyncio.Event.set, True), (asyncio.Event.clear, False)],
    )
    async def test_lost_grant_acknowledgements_do_not_transfer_permission(
        self,
        jetstream: OpenJetStream,
        jetstream_server: RunningServer,
        transition: Callable[[asyncio.Event], None],
        winner_live: bool,
    ) -> None:
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (host, recipient):
            host.roster = recipient.roster = roster
            wake = await transfer(host, recipient, opening(), SOURCE, WORKER, [])
            assignment = Assignment.for_wake(roster[WORKER.name], wake)
            right = Consumed(member=WORKER.name, assignment=assignment)
            subjects = host.history.stream.subjects
            active = asyncio.Event()
            active.set()
            async with (
                asyncio.timeout(HUNG_TEST_GUARD),
                gated_guard(jetstream_server, subjects, lose_ack=True) as (a, ga),
                gated_guard(jetstream_server, subjects, lose_ack=True) as (b, gb),
                asyncio.TaskGroup() as jobs,
            ):
                a.roster = b.roster = roster
                a.clock = b.clock = host.clock
                first = jobs.create_task(a.consume(right, active.is_set))
                second = jobs.create_task(b.consume(right, lambda: True))
                left, right_gate = await ga.attempts.get(), await gb.attempts.get()
                transition(active)
                left.set()
                assert await first is winner_live
                right_gate.set()
                assert not await second
            assert not await host.consume(right, lambda: True)
            fresh = await recipient.history.lookup(wake.task_id)
            assert fresh.task.consumed == {right.key}

    async def test_cancel_during_grant_append_consumes_without_granting(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer, tmp_path: Path
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            guards(jetstream) as (a, b),
            gated_guard(jetstream_server, a.history.stream.subjects) as (guard, gate),
        ):
            a.roster = b.roster = guard.roster = roster
            guard.clock = a.clock
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            grant = Grant(assignment=Assignment.for_wake(launch, wake))
            async with (
                remote_turn(tmp_path, guard, launch, wake) as proxy,
                asyncio.TaskGroup() as jobs,
            ):
                response = jobs.create_task(proxy.handle(grant))
                release = await gate.attempts.get()
                proxy.cancel(wake.task_id)
                await proxy.finished.wait()
                release.set()
                assert await response == Result(ok=False)
            right = Consumed(member=WORKER.name, assignment=grant.assignment)
            assert not await b.consume(right, lambda: True)

    async def test_final_reply_keeps_receipt_live_without_authorizing_consent(
        self, jetstream: OpenJetStream
    ) -> None:
        launch = uuid7()
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = {SOURCE.name: uuid7(), WORKER.name: launch}
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            right = Consumed(
                member=WORKER.name, assignment=Assignment.for_wake(launch, wake)
            )
            assert await b.consume(right, lambda: True)
            await transfer(b, a, reply(wake, Kind.RESULT), WORKER, SOURCE)
            assert b.live_remote(WORKER.name, wake)
            assert not await b.confirm_remote(WORKER.name, wake)
            assert not await b.consume(right, lambda: True)

    async def test_one_way_wake_can_be_granted_once_without_consent(
        self, jetstream: OpenJetStream
    ) -> None:
        launch = uuid7()
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = {SOURCE.name: uuid7(), WORKER.name: launch}
            request = opening()
            request.conversation = presets.notification()
            wake = await transfer(a, b, request, SOURCE, WORKER, [])
            right = Consumed(
                member=WORKER.name, assignment=Assignment.for_wake(launch, wake)
            )
            assert await b.consume(right, lambda: True)
            assert not await a.consume(right, lambda: True)
            assert not await b.confirm_remote(WORKER.name, wake)

    async def test_exact_parent_and_launch_are_required_for_approval(
        self, jetstream: OpenJetStream
    ) -> None:
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = roster
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            assignment = Assignment.for_wake(roster[WORKER.name], wake)
            proposal = Proposal(
                conversation_id=wake.conversation_id,
                in_reply_to=wake.id,
                delivery_attempt=1,
                operation_id=uuid7(),
                action="run",
                target="checks",
                reason="private",
            )
            with pytest.raises(ValueError, match="parent"):
                Consumed.approval(
                    WORKER.name,
                    assignment,
                    proposal.model_copy(update={"in_reply_to": uuid7()}),
                    "owner",
                )
            right = Consumed.approval(WORKER.name, assignment, proposal, "owner")
            assert proposal.reason not in right.model_dump_json()
            b.roster = {**roster, WORKER.name: uuid7()}
            assert not await b.consume(right, lambda: True)
            b.roster = roster
            issued = await asyncio.gather(
                a.consume(right, lambda: True), b.consume(right, lambda: True)
            )
            assert sorted(issued) == [False, True]
            other = Consumed.approval(
                WORKER.name,
                assignment,
                proposal.model_copy(update={"action": "change"}),
                "owner",
            )
            assert not await a.consume(other, lambda: True)

    @pytest.mark.parametrize(
        ("replacement", "verdict", "uses"),
        [(None, Verdict.APPROVED, 1), (UUID(int=1), Verdict.UNAVAILABLE, 0)],
        ids=["current", "restarted"],
    )
    async def test_approval_rechecks_the_launch_after_waiting_for_owner(
        self,
        jetstream: OpenJetStream,
        replacement: UUID | None,
        verdict: Verdict,
        uses: int,
    ) -> None:
        async with (
            guards(jetstream) as (host, reader),
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            launch = uuid7()
            authority = worker_authority(launch)
            host.authorities[WORKER.name] = authority
            wake = await transfer(host, host, opening(), SOURCE, WORKER, [])
            proposal = Proposal(
                conversation_id=wake.conversation_id,
                in_reply_to=wake.id,
                delivery_attempt=1,
                operation_id=uuid7(),
                action="run",
                target="tests",
                reason="verify",
            )
            chat = LocalChat()
            approvals = Approvals(chat, "owner", host.remaining, guard=host)
            approvals.open(wake.task_id, "thread")
            async with asyncio.TaskGroup() as group:
                approval = group.create_task(
                    approvals.request(
                        WORKER.name, authority, proposal, wake, lambda: True
                    )
                )
                thread, card, post = await chat.posts.get()
                decision = Decision("owner", thread, post.id, card.token, True)
                assert approvals.decide(decision)
                authority.launch_id = replacement or launch
            assert approval.result() == verdict
            assert not approvals.decide(decision)
            view = await reader.history.lookup(wake.task_id)
            assert view.task.bindings[WORKER.name] == launch
            assert len(view.task.consumed) == uses

    async def test_declared_delegation_never_provisions_a_new_member(
        self, jetstream: OpenJetStream
    ) -> None:
        manager = SpawnContract(
            WORKER.name, can_talk_to=[SOURCE.name, "peer", "absent"]
        )
        roster = {SOURCE.name: uuid7(), manager.name: uuid7(), "peer": uuid7()}
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = roster
            request = opening()
            request.delegates[manager.name] = presets.request_reply()
            wake = await transfer(a, b, request, SOURCE, manager, [])
            denied = await b.reserve(
                reply(wake, Delegation(delegate_to="absent")),
                manager,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            assert_refused(denied.receipt, Reason.PERMISSION)
            mutation = creation(b, roster[manager.name], wake, "absent")
            with pytest.raises(ValueError, match="creation unavailable"):
                await mutation.reserve(5)
            allowed = await b.reserve(
                reply(wake, Delegation(delegate_to="peer")),
                manager,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            assert isinstance(allowed, Reserved)
            roster[manager.name] = uuid7()
            refused = await b.reserve(
                reply(wake, Kind.RESULT),
                manager,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            assert_refused(refused.receipt, Reason.PERMISSION)

    async def test_one_of_two_incompatible_replies_can_be_published(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            root = await transfer(a, b, opening(), SOURCE, WORKER, [])
            replies = await asyncio.gather(
                a.reserve(
                    reply(root, Kind.RESULT),
                    WORKER,
                    lambda: True,
                    attempt=root.delivery_attempt,
                ),
                b.reserve(
                    reply(root, Kind.UPDATE),
                    WORKER,
                    lambda: True,
                    attempt=root.delivery_attempt,
                ),
            )
            (winner,) = [r for r in replies if isinstance(r, Reserved)]
            (loser,) = [r for r in replies if isinstance(r, Sent)]
            assert winner.envelope.in_reply_to == root.id
            assert_refused(loser.receipt, Reason.CONFLICT)

    @pytest.mark.parametrize(
        ("second", "limit", "error"),
        [("one", 2, "pending child"), ("two", 1, "creation limit reached")],
    )
    async def test_pending_local_activation_counts_against_creation_limit(
        self, jetstream: OpenJetStream, second: str, limit: int, error: str
    ) -> None:
        async with guards(jetstream) as (a, b):
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            actor = uuid7()
            operations = [
                creation(a, actor, wake, "one"),
                creation(b, actor, wake, second),
            ]
            outcomes = await asyncio.gather(
                *(op.reserve(limit) for op in operations), return_exceptions=True
            )
            assert outcomes.count(None) == 1
            (failure,) = [
                result for result in outcomes if isinstance(result, ValueError)
            ]
            assert str(failure) == error
            view = await a.history.lookup(wake.task_id)
            assert len(view.task.mutations) == 1
