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
from tachles.contract.conversation import Budget, Kind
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
    agent_link,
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
            assert await b.confirm_remote(WORKER.name, wake)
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

    async def test_approval_rejects_a_mismatched_parent(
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

    async def test_approval_record_omits_the_proposal_reason(
        self, jetstream: OpenJetStream
    ) -> None:
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = roster
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            proposal = Proposal(
                conversation_id=wake.conversation_id,
                in_reply_to=wake.id,
                delivery_attempt=1,
                operation_id=uuid7(),
                action="run",
                target="checks",
                reason="private",
            )
            right = Consumed.approval(
                WORKER.name,
                Assignment.for_wake(roster[WORKER.name], wake),
                proposal,
                "owner",
            )
            assert proposal.reason not in right.model_dump_json()

    async def test_approval_requires_the_current_launch(
        self, jetstream: OpenJetStream
    ) -> None:
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = roster
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            proposal = Proposal(
                conversation_id=wake.conversation_id,
                in_reply_to=wake.id,
                delivery_attempt=1,
                operation_id=uuid7(),
                action="run",
                target="checks",
                reason="private",
            )
            right = Consumed.approval(
                WORKER.name,
                Assignment.for_wake(roster[WORKER.name], wake),
                proposal,
                "owner",
            )
            b.roster = {**roster, WORKER.name: uuid7()}
            assert not await b.consume(right, lambda: True)

    async def test_one_of_two_approvals_can_be_consumed(
        self, jetstream: OpenJetStream
    ) -> None:
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = roster
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            proposal = Proposal(
                conversation_id=wake.conversation_id,
                in_reply_to=wake.id,
                delivery_attempt=1,
                operation_id=uuid7(),
                action="run",
                target="checks",
                reason="private",
            )
            right = Consumed.approval(
                WORKER.name,
                Assignment.for_wake(roster[WORKER.name], wake),
                proposal,
                "owner",
            )
            issued = await asyncio.gather(
                a.consume(right, lambda: True), b.consume(right, lambda: True)
            )
            assert sorted(issued) == [False, True]
            other = Consumed.approval(
                WORKER.name,
                Assignment.for_wake(roster[WORKER.name], wake),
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
            approvals = Approvals(chat, "owner", host.approval_window, guard=host)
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

    async def test_declared_delegation_refuses_an_undeclared_peer(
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

    async def test_declared_creation_is_unavailable(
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
            mutation = creation(b, roster[manager.name], wake, "absent")
            with pytest.raises(ValueError, match="creation unavailable"):
                await mutation.reserve(5)

    async def test_declared_delegation_allows_a_roster_peer(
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
            allowed = await b.reserve(
                reply(wake, Delegation(delegate_to="peer")),
                manager,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            assert isinstance(allowed, Reserved)

    async def test_declared_reply_refuses_a_replaced_launch(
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
            actor = uuid7()
            a.authorities[WORKER.name] = worker_authority(actor)
            b.authorities[WORKER.name] = worker_authority(actor)
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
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

    async def test_mismatched_roster_launch_is_refused_before_opening(
        self, jetstream: OpenJetStream
    ) -> None:
        roster_launch, live_launch = uuid7(), uuid7()
        async with guards(jetstream) as (host, reader):
            host.roster = reader.roster = {
                SOURCE.name: uuid7(),
                WORKER.name: roster_launch,
            }
            host.authorities[WORKER.name] = worker_authority(live_launch)
            request = opening()
            refused = await host.reserve(request, SOURCE, lambda: True)
            assert_refused(refused.receipt, Reason.PERMISSION)
            sent = await agent_link(host, SOURCE).send(opening())
            assert_refused(sent.receipt, Reason.PERMISSION)
            assert await host.history.lookup(request.operation_id) is None
            host.authorities[WORKER.name] = worker_authority(roster_launch)
            wake = await transfer(host, reader, opening(), SOURCE, WORKER, [])
            assert wake.task_id

    async def test_local_creation_requires_the_admitted_launch(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            launch = uuid7()
            a.authorities[WORKER.name] = worker_authority(launch)
            b.authorities[WORKER.name] = worker_authority(launch)
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            assert await creation(a, launch, wake, "one").reserve(5) is None
            with pytest.raises(ValueError, match="inactive wake"):
                await creation(b, uuid7(), wake, "two").reserve(5)

    async def test_approval_closes_when_the_turn_target_is_reached(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, _reader):
            launch = uuid7()
            authority = worker_authority(launch)
            host.authorities[WORKER.name] = authority
            wake = await transfer(
                host, host, opening(Budget(turns=1)), SOURCE, WORKER, []
            )
            assert host.approval_window(wake.task_id) == 0
            chat = LocalChat()
            approvals = Approvals(chat, "owner", host.approval_window, guard=host)
            approvals.open(wake.task_id, "thread")
            verdict = await approvals.request(
                WORKER.name,
                authority,
                Proposal(
                    conversation_id=wake.conversation_id,
                    in_reply_to=wake.id,
                    delivery_attempt=wake.delivery_attempt,
                    operation_id=uuid7(),
                    action="run",
                    target="tests",
                    reason="verify",
                ),
                wake,
                lambda: True,
            )
            assert verdict == Verdict.UNAVAILABLE
            assert chat.posts.empty()

    async def test_requester_can_consume_approval_on_a_child_update(
        self, jetstream: OpenJetStream
    ) -> None:
        manager = SpawnContract(WORKER.name, can_talk_to=[SOURCE.name, "reviewer"])
        reviewer = SpawnContract("reviewer", can_talk_to=[WORKER.name])
        roster = {SOURCE.name: uuid7(), manager.name: uuid7(), reviewer.name: uuid7()}
        async with guards(jetstream) as (host, peer):
            host.roster = peer.roster = roster
            peer.authorities[manager.name] = worker_authority(roster[manager.name])
            request = opening()
            request.delegates[manager.name] = presets.collaboration()
            opening_wake = await transfer(host, peer, request, SOURCE, manager, [])
            child = await transfer(
                peer,
                host,
                reply(opening_wake, Delegation(delegate_to=reviewer.name)),
                manager,
                reviewer,
                [],
            )
            update_wake = await transfer(
                host, peer, reply(child, Kind.UPDATE), reviewer, manager, []
            )
            chat = LocalChat()
            approvals = Approvals(chat, "owner", peer.approval_window, guard=peer)
            approvals.open(update_wake.task_id, "thread")
            async with asyncio.TaskGroup() as group:
                pending = group.create_task(
                    approvals.request(
                        manager.name,
                        peer.authorities[manager.name],
                        Proposal(
                            conversation_id=update_wake.conversation_id,
                            in_reply_to=update_wake.id,
                            delivery_attempt=update_wake.delivery_attempt,
                            operation_id=uuid7(),
                            action="run",
                            target="tests",
                            reason="verify",
                        ),
                        update_wake,
                        lambda: True,
                    )
                )
                thread, card, post = await chat.posts.get()
                assert approvals.decide(
                    Decision("owner", thread, post.id, card.token, True)
                )
            assert pending.result() == Verdict.APPROVED

    async def test_unrostered_admission_binds_the_local_launch(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            launch = uuid7()
            b.authorities[WORKER.name] = worker_authority(launch)
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            view = await b.history.lookup(wake.task_id)
            assert view.task.bindings[WORKER.name] == launch
            chat = LocalChat()
            approvals = Approvals(chat, "owner", b.approval_window, guard=b)
            approvals.open(wake.task_id, "thread")
            async with asyncio.TaskGroup() as group:
                pending = group.create_task(
                    approvals.request(
                        WORKER.name,
                        b.authorities[WORKER.name],
                        Proposal(
                            conversation_id=wake.conversation_id,
                            in_reply_to=wake.id,
                            delivery_attempt=wake.delivery_attempt,
                            operation_id=uuid7(),
                            action="run",
                            target="tests",
                            reason="verify",
                        ),
                        wake,
                        lambda: True,
                    )
                )
                thread, card, post = await chat.posts.get()
                assert approvals.decide(
                    Decision("owner", thread, post.id, card.token, True)
                )
            assert pending.result() == Verdict.APPROVED

    async def test_child_approval_closes_after_the_owner_branch_ends(
        self, jetstream: OpenJetStream
    ) -> None:
        manager = SpawnContract(WORKER.name, can_talk_to=[SOURCE.name, "peer"])
        child = SpawnContract("peer", can_talk_to=[WORKER.name])
        roster = {SOURCE.name: uuid7(), manager.name: uuid7(), child.name: uuid7()}
        async with guards(jetstream) as (host, peer):
            host.roster = peer.roster = roster
            host.authorities[child.name] = worker_authority(roster[child.name])
            request = opening()
            request.delegates[manager.name] = presets.collaboration()
            opening_wake = await transfer(host, peer, request, SOURCE, manager, [])
            child_wake = await transfer(
                peer,
                host,
                reply(opening_wake, Delegation(delegate_to=child.name)),
                manager,
                child,
                [],
            )
            await transfer(
                peer, host, reply(opening_wake, Kind.RESULT), manager, SOURCE, []
            )
            assert host.approval_window(child_wake.task_id) == 0
            chat = LocalChat()
            approvals = Approvals(chat, "owner", host.approval_window, guard=host)
            approvals.open(child_wake.task_id, "thread")
            verdict = await approvals.request(
                child.name,
                host.authorities[child.name],
                Proposal(
                    conversation_id=child_wake.conversation_id,
                    in_reply_to=child_wake.id,
                    delivery_attempt=child_wake.delivery_attempt,
                    operation_id=uuid7(),
                    action="run",
                    target="tests",
                    reason="verify",
                ),
                child_wake,
                lambda: True,
            )
            assert verdict == Verdict.UNAVAILABLE
            assert chat.posts.empty()

    async def test_same_turn_delegation_survives_a_question(
        self, jetstream: OpenJetStream
    ) -> None:
        manager = SpawnContract(WORKER.name, can_talk_to=[SOURCE.name, "reviewer"])
        reviewer = SpawnContract("reviewer", can_talk_to=[WORKER.name])
        roster = {SOURCE.name: uuid7(), manager.name: uuid7(), reviewer.name: uuid7()}
        async with guards(jetstream) as (host, peer):
            host.roster = peer.roster = roster
            request = opening()
            request.delegates[manager.name] = presets.collaboration()
            wake = await transfer(host, peer, request, SOURCE, manager, [])
            await transfer(peer, host, reply(wake, Kind.QUESTION), manager, SOURCE, [])
            delegated = await peer.reserve(
                reply(wake, Delegation(delegate_to=reviewer.name)),
                manager,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            assert isinstance(delegated, Reserved)

    async def test_unsent_opening_releases_the_withdrawn_launch(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer
    ) -> None:
        first, second = uuid7(), uuid7()
        async with (
            guards(jetstream) as (reader, recipient),
            gated_guard(jetstream_server, reader.history.stream.subjects) as (
                guard,
                gate,
            ),
        ):
            guard.clock = reader.clock
            authority = worker_authority(first)
            guard.authorities[WORKER.name] = authority
            recipient.clock = reader.clock
            recipient.authorities[WORKER.name] = worker_authority(second)
            request = opening()
            pending = asyncio.create_task(guard.reserve(request, SOURCE, lambda: True))
            release = await gate.attempts.get()
            authority.launch_id = second
            release.set()
            unsent_release = await asyncio.wait_for(gate.attempts.get(), 5)
            unsent_release.set()
            outcome = await pending
            assert_refused(outcome.receipt, Reason.PERMISSION)
            task = (await reader.history.lookup(request.operation_id)).task
            assert WORKER.name not in task.bindings
            retry = await recipient.reserve(request, SOURCE, lambda: True)
            assert isinstance(retry, Reserved)

    async def test_stale_attempt_cannot_consume_a_grant(
        self, jetstream: OpenJetStream
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = roster
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            stale = Assignment.for_wake(launch, wake).model_copy(update={"attempt": 2})
            right = Consumed(member=WORKER.name, assignment=stale)
            assert not await b.consume(right, lambda: True)

    async def test_opening_outside_the_roster_is_refused(
        self, jetstream: OpenJetStream
    ) -> None:
        source = SpawnContract(SOURCE.name, can_talk_to=[WORKER.name, "absent"])
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (host, _reader):
            host.roster = roster
            request = opening()
            request.target = "absent"
            refused = await host.reserve(request, source, lambda: True)
            assert_refused(refused.receipt, Reason.PERMISSION)
            assert await host.history.lookup(request.operation_id) is None

    async def test_stale_management_wake_cannot_reserve_creation(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            launch = uuid7()
            a.authorities[WORKER.name] = worker_authority(launch)
            b.authorities[WORKER.name] = worker_authority(launch)
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            stale = wake.model_copy(update={"delivery_attempt": 2})
            with pytest.raises(ValueError, match="inactive wake"):
                await creation(b, launch, stale, "one").reserve(5)

    async def test_denied_approval_does_not_consume_the_right(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, reader):
            launch = uuid7()
            authority = worker_authority(launch)
            host.authorities[WORKER.name] = authority
            wake = await transfer(host, host, opening(), SOURCE, WORKER, [])
            chat = LocalChat()
            approvals = Approvals(chat, "owner", host.approval_window, guard=host)
            approvals.open(wake.task_id, "thread")
            async with asyncio.TaskGroup() as group:
                pending = group.create_task(
                    approvals.request(
                        WORKER.name,
                        authority,
                        Proposal(
                            conversation_id=wake.conversation_id,
                            in_reply_to=wake.id,
                            delivery_attempt=wake.delivery_attempt,
                            operation_id=uuid7(),
                            action="run",
                            target="tests",
                            reason="verify",
                        ),
                        wake,
                        lambda: True,
                    )
                )
                thread, card, post = await chat.posts.get()
                assert approvals.decide(
                    Decision("owner", thread, post.id, card.token, False)
                )
            assert pending.result() == Verdict.DENIED
            view = await reader.history.lookup(wake.task_id)
            assert view.task.consumed == set()

    async def test_delegation_closes_after_the_parent_branch_ends(
        self, jetstream: OpenJetStream
    ) -> None:
        manager = SpawnContract(WORKER.name, can_talk_to=[SOURCE.name, "reviewer"])
        roster = {SOURCE.name: uuid7(), manager.name: uuid7(), "reviewer": uuid7()}
        async with guards(jetstream) as (host, peer):
            host.roster = peer.roster = roster
            request = opening()
            request.delegates[manager.name] = presets.collaboration()
            wake = await transfer(host, peer, request, SOURCE, manager, [])
            await transfer(peer, host, reply(wake, Kind.RESULT), manager, SOURCE, [])
            refused = await peer.reserve(
                reply(wake, Delegation(delegate_to="reviewer")),
                manager,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            assert_refused(refused.receipt, Reason.CLOSED)

    async def test_proxy_grant_records_the_right_and_returns_a_live_grant(
        self, jetstream: OpenJetStream, tmp_path: Path
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = roster
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            grant = Grant(assignment=Assignment.for_wake(launch, wake))
            async with remote_turn(tmp_path, b, launch, wake) as proxy:
                result = await proxy.handle(grant)
                assert result.ok
                view = await b.history.lookup(wake.task_id)
                right = Consumed(member=WORKER.name, assignment=grant.assignment)
                assert view.task.consumed == {right.key}
                proxy.cancel(wake.task_id)
                await proxy.finished.wait()
