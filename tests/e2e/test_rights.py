"""Compete for task-scoped rights over independent guard connections."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from uuid import UUID, uuid7

import pytest

from tachles.broker.server import RunningServer
from tachles.bus.errors import StreamFull
from tachles.contract import presets
from tachles.contract.approval import Proposal, Verdict
from tachles.contract.conversation import Budget, Kind
from tachles.contract.protocol import (
    Delegation,
    Manage,
    Reason,
    Received,
    Refused,
    Sent,
)
from tachles.contract.remote import Assignment, ConsentRequest, Grant, Result
from tachles.contract.spawn import SpawnContract
from tachles.contract.team import Action, ManagementStatus, ReplaceAgent, StopAgent
from tachles.sidecar.rights import Consumed
from tachles.sidecar.state import Reserved
from tachles.spawner.approvals import Approvals
from tachles.spawner.consent import OwnerConsent
from tachles.spawner.mutations import Reservation
from tachles.spawner.remote import binding
from tachles.spawner.transport import Session
from tachles.steering.chat import Decision
from tests.toolkit.chat import LocalChat
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    assert_refused,
    incoming,
    opening,
    reply,
)
from tests.toolkit.history import (
    agent_link,
    creation,
    gated_guard,
    guards,
    remote_turn,
    transfer,
    worker_authority,
)
from tests.toolkit.hub import hub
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

    @pytest.mark.parametrize(
        "field",
        ["conversation_id", "in_reply_to", "delivery_attempt"],
    )
    async def test_approval_rejects_a_mismatched_parent(
        self, jetstream: OpenJetStream, field: str
    ) -> None:
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = roster
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            assignment = Assignment.for_wake(roster[WORKER.name], wake)
            proposal = Proposal(
                conversation_id=wake.conversation_id,
                in_reply_to=wake.id,
                delivery_attempt=wake.delivery_attempt,
                operation_id=uuid7(),
                action="run",
                target="checks",
                reason="private",
            )
            mismatch = {
                "conversation_id": uuid7(),
                "in_reply_to": uuid7(),
                "delivery_attempt": wake.delivery_attempt + 1,
            }
            with pytest.raises(ValueError, match="parent"):
                Consumed.approval(
                    WORKER.name,
                    assignment,
                    proposal.model_copy(update={field: mismatch[field]}),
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
                delivery_attempt=wake.delivery_attempt,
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
                delivery_attempt=wake.delivery_attempt,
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
                delivery_attempt=wake.delivery_attempt,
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
                delivery_attempt=wake.delivery_attempt,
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
            right = Consumed.approval(
                WORKER.name,
                Assignment.for_wake(launch, wake),
                proposal,
                "owner",
            )
            assert view.task.bindings[WORKER.name] == launch
            assert view.task.consumed == ({right.key} if uses else set())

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
            result = reply(root, Kind.RESULT)
            update = reply(root, Kind.UPDATE)
            replies = await asyncio.gather(
                a.reserve(
                    result,
                    WORKER,
                    lambda: True,
                    attempt=root.delivery_attempt,
                ),
                b.reserve(
                    update,
                    WORKER,
                    lambda: True,
                    attempt=root.delivery_attempt,
                ),
            )
            observed = []
            for outcome in replies:
                if isinstance(outcome, Reserved):
                    observed.append(
                        (
                            "reserved",
                            outcome.envelope.in_reply_to,
                            outcome.envelope.kind,
                        )
                    )
                elif isinstance(outcome, Sent) and isinstance(outcome.receipt, Refused):
                    observed.append(
                        ("refused", outcome.receipt.code, outcome.receipt.operation_id)
                    )
                else:
                    observed.append(("other", outcome))
            assert sorted(observed, key=str) in (
                [
                    ("refused", Reason.CONFLICT, update.operation_id),
                    ("reserved", root.id, Kind.RESULT),
                ],
                [
                    ("refused", Reason.CONFLICT, result.operation_id),
                    ("reserved", root.id, Kind.UPDATE),
                ],
            )

    async def test_pending_local_activation_refuses_the_same_child_name(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            actor = uuid7()
            a.authorities[WORKER.name] = worker_authority(actor)
            b.authorities[WORKER.name] = worker_authority(actor)
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            first, second = (
                creation(a, actor, wake, "one"),
                creation(b, actor, wake, "one"),
            )
            outcomes = await asyncio.gather(
                first.reserve(2), second.reserve(2), return_exceptions=True
            )
            assert (
                outcomes[0] is None
                and isinstance(outcomes[1], ValueError)
                and str(outcomes[1]) == "pending child"
            ) or (
                outcomes[1] is None
                and isinstance(outcomes[0], ValueError)
                and str(outcomes[0]) == "pending child"
            )
            view = await a.history.lookup(wake.task_id)
            assert {record.child for record in view.task.mutations.values()} == {"one"}

    async def test_creation_limit_refuses_a_second_reserved_child(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            actor = uuid7()
            a.authorities[WORKER.name] = worker_authority(actor)
            b.authorities[WORKER.name] = worker_authority(actor)
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            first, second = (
                creation(a, actor, wake, "one"),
                creation(b, actor, wake, "two"),
            )
            outcomes = await asyncio.gather(
                first.reserve(1), second.reserve(1), return_exceptions=True
            )
            assert (
                outcomes[0] is None
                and isinstance(outcomes[1], ValueError)
                and str(outcomes[1]) == "creation limit reached"
            ) or (
                outcomes[1] is None
                and isinstance(outcomes[0], ValueError)
                and str(outcomes[0]) == "creation limit reached"
            )
            view = await a.history.lookup(wake.task_id)
            winner = first if outcomes[0] is None else second
            assert {record.child for record in view.task.mutations.values()} == {
                winner.request.arguments.name
            }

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
            retry = opening()
            wake = await transfer(host, reader, retry, SOURCE, WORKER, [])
            assert wake.task_id == retry.operation_id
            view = await host.history.lookup(wake.task_id)
            assert view.task.bindings[WORKER.name] == roster_launch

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
            unsent_release = await gate.attempts.get()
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

    async def test_consume_rejects_a_mismatched_assignment_proxy(
        self, jetstream: OpenJetStream
    ) -> None:
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (a, b):
            a.roster = b.roster = roster
            wake = await transfer(a, b, opening(), SOURCE, WORKER, [])
            right = Consumed(
                member=WORKER.name,
                assignment=Assignment.for_wake(uuid7(), wake),
            )
            assert not await b.consume(right, lambda: True)

    async def test_unrostered_remote_admission_binds_the_live_launch(
        self, jetstream: OpenJetStream
    ) -> None:
        launch = uuid7()
        async with guards(jetstream) as (sender, recipient):
            recipient.remotes[WORKER.name] = (SOURCE.name, "host", "peer", "owner")
            authority = worker_authority(launch)
            authority.connected = lambda: True
            recipient.authorities[WORKER.name] = authority
            sending = agent_link(sender, SOURCE)
            receiving = agent_link(recipient, WORKER)
            bus = recipient.history.stream.connection
            messages = await bus.subscribe(WORKER.subject)
            await bus.flush()
            receipt = await sending.send(opening())
            delivery = receiving.decode(await messages.next(HUNG_TEST_GUARD))
            assert delivery and delivery.envelope.id == receipt.receipt.message_id
            assert receiving.offer(delivery)
            claimed = await recipient.admit(delivery, WORKER, lambda: True, wake=True)
            assert claimed.task_id == receipt.receipt.task_id
            view = await recipient.history.lookup(claimed.task_id)
            assert view.task.bindings[WORKER.name] == launch
            right = Consumed(
                member=WORKER.name, assignment=Assignment.for_wake(launch, claimed)
            )
            assert await recipient.consume(right, lambda: True)

    async def test_approval_closes_after_a_differently_ruled_child_ends(
        self, jetstream: OpenJetStream
    ) -> None:
        manager = SpawnContract(WORKER.name, can_talk_to=[SOURCE.name, "peer"])
        child = SpawnContract("peer", can_talk_to=[WORKER.name])
        roster = {SOURCE.name: uuid7(), manager.name: uuid7(), child.name: uuid7()}
        async with guards(jetstream) as (host, peer):
            host.roster = peer.roster = roster
            host.authorities[manager.name] = worker_authority(roster[manager.name])
            peer.authorities[manager.name] = worker_authority(roster[manager.name])
            request = opening()
            request.delegates[manager.name] = presets.request_reply()
            opening_wake = await transfer(host, peer, request, SOURCE, manager, [])
            child_wake = await transfer(
                peer,
                host,
                reply(opening_wake, Delegation(delegate_to=child.name)),
                manager,
                child,
                [],
            )
            result_wake = await transfer(
                host, peer, reply(child_wake, Kind.RESULT), child, manager, []
            )
            chat = LocalChat()
            approvals = Approvals(chat, "owner", peer.approval_window, guard=peer)
            approvals.open(result_wake.task_id, "thread")
            verdict = await approvals.request(
                manager.name,
                peer.authorities[manager.name],
                Proposal(
                    conversation_id=result_wake.conversation_id,
                    in_reply_to=result_wake.id,
                    delivery_attempt=result_wake.delivery_attempt,
                    operation_id=uuid7(),
                    action="run",
                    target="tests",
                    reason="verify",
                ),
                result_wake,
                lambda: True,
            )
            assert verdict == Verdict.UNAVAILABLE
            assert chat.posts.empty()
            view = await peer.history.lookup(result_wake.task_id)
            assert view.task.consumed == set()
            assert not view.task.approval_permits(result_wake.conversation_id)

    async def test_unsent_delegation_releases_the_withdrawn_launch(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer
    ) -> None:
        manager = SpawnContract(WORKER.name, can_talk_to=[SOURCE.name, "reviewer"])
        reviewer = SpawnContract("reviewer", can_talk_to=[WORKER.name])
        first, second = uuid7(), uuid7()
        async with (
            guards(jetstream) as (reader, recipient),
            gated_guard(jetstream_server, reader.history.stream.subjects) as (
                guard,
                gate,
            ),
        ):
            guard.clock = reader.clock
            recipient.clock = reader.clock
            request = opening()
            request.delegates[manager.name] = presets.collaboration()
            opening_wake = await transfer(
                reader, recipient, request, SOURCE, manager, []
            )
            authority = worker_authority(first)
            guard.authorities[reviewer.name] = authority
            recipient.authorities[reviewer.name] = worker_authority(second)
            delegated = reply(opening_wake, Delegation(delegate_to=reviewer.name))
            pending = asyncio.create_task(
                guard.reserve(
                    delegated,
                    manager,
                    lambda: True,
                    attempt=opening_wake.delivery_attempt,
                )
            )
            release = await gate.attempts.get()
            authority.launch_id = second
            release.set()
            unsent_release = await gate.attempts.get()
            unsent_release.set()
            outcome = await pending
            assert_refused(outcome.receipt, Reason.PERMISSION)
            task = (await reader.history.lookup(opening_wake.task_id)).task
            assert reviewer.name not in task.bindings
            retry = await recipient.reserve(
                delegated,
                manager,
                lambda: True,
                attempt=opening_wake.delivery_attempt,
            )
            assert isinstance(retry, Reserved)

    async def test_superseded_management_wake_cannot_reserve_creation(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            launch = uuid7()
            a.authorities[WORKER.name] = worker_authority(launch)
            b.authorities[WORKER.name] = worker_authority(launch)
            first = await transfer(a, b, opening(), SOURCE, WORKER, [])
            question = await transfer(
                b, a, reply(first, Kind.QUESTION), WORKER, SOURCE, []
            )
            later = await transfer(
                a, b, reply(question, Kind.ANSWER), SOURCE, WORKER, []
            )
            with pytest.raises(ValueError, match="inactive wake"):
                await creation(b, launch, first, "one").reserve(5)
            assert await creation(b, launch, later, "two").reserve(5) is None

    async def test_full_history_reraises_stream_full_from_consume(
        self, jetstream: OpenJetStream
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with guards(jetstream, capacity=3072) as (host, worker):
            host.roster = worker.roster = roster
            wake = await transfer(host, worker, opening(), SOURCE, WORKER, [])
            right = Consumed(
                member=WORKER.name, assignment=Assignment.for_wake(launch, wake)
            )
            with pytest.raises(StreamFull):
                await worker.consume(right, lambda: True)
            assert worker.paused

    async def test_failed_remote_confirm_keeps_the_approved_decision(
        self, jetstream: OpenJetStream, tmp_path: Path
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with guards(jetstream) as (sender, guard):
            sender.roster = guard.roster = roster
            wake = await transfer(sender, guard, opening(), SOURCE, WORKER, [])
            auth = worker_authority(launch, wake)
            guard.authorities[WORKER.name] = auth
            guard.remotes[WORKER.name] = (SOURCE.name, "alpha", "beta", "owner")
            chat = LocalChat()
            approvals = Approvals(chat, "owner", guard.approval_window, guard=guard)
            approvals.open(wake.task_id, "thread")
            live = False

            async def receive(_request: object) -> Result:
                return await asyncio.get_running_loop().create_future()

            async with hub(tmp_path) as (left, right), asyncio.TaskGroup() as group:
                route = binding("owner", WORKER)
                owner = Session(left, route, receive)
                peer = Session(right, route, receive)

                async def listen() -> None:
                    async with peer.open(worker=True):
                        await peer.closed.wait()

                group.create_task(listen())
                async with owner.open():
                    auth.connected = owner.live
                    consent = OwnerConsent(owner, guard, auth, approvals)
                    assert consent.store
                    await consent.store.purge()
                    proposal = Proposal(
                        conversation_id=wake.conversation_id,
                        in_reply_to=wake.id,
                        delivery_attempt=wake.delivery_attempt,
                        operation_id=uuid7(),
                        action="run",
                        target="tests",
                        reason="verify",
                    )
                    request = ConsentRequest(
                        assignment=Assignment.for_wake(launch, wake),
                        proposal=proposal,
                        native=False,
                    )
                    async with asyncio.TaskGroup() as asking:
                        pending = asking.create_task(
                            consent.decide(request, wake, lambda: True)
                        )
                        thread, card, post = await chat.posts.get()
                        approvals.decide(
                            Decision("owner", thread, post.id, card.token, True)
                        )
                    assert pending.result().ok
                    confirm = request.model_copy(update={"confirm": Verdict.APPROVED})
                    failed = await consent.decide(confirm, wake, lambda: live)
                    assert not failed.ok
                    live = True
                    retried = await consent.decide(confirm, wake, lambda: live)
                    assert retried.ok
                    view = await guard.history.lookup(wake.task_id)
                    right = Consumed.approval(
                        WORKER.name,
                        request.assignment,
                        proposal,
                        "owner",
                    )
                    assert view.task.consumed == {right.key}

    async def test_opening_from_outside_the_roster_is_refused(
        self, jetstream: OpenJetStream
    ) -> None:
        roster = {WORKER.name: uuid7()}
        async with guards(jetstream) as (host, _reader):
            host.roster = roster
            request = opening()
            refused = await host.reserve(request, SOURCE, lambda: True)
            assert_refused(refused.receipt, Reason.PERMISSION)
            assert await host.history.lookup(request.operation_id) is None

    async def test_later_answer_closes_the_original_delegation_wake(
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
            question = await transfer(
                peer, host, reply(wake, Kind.QUESTION), manager, SOURCE, []
            )
            await transfer(
                host, peer, reply(question, Kind.ANSWER), SOURCE, manager, []
            )
            refused = await peer.reserve(
                reply(wake, Delegation(delegate_to=reviewer.name)),
                manager,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            assert_refused(refused.receipt, Reason.CLOSED)

    async def test_exact_grant_retry_recovers_the_issued_grant(
        self, jetstream: OpenJetStream, tmp_path: Path
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with guards(jetstream) as (host, worker):
            host.roster = worker.roster = roster
            wake = await transfer(host, worker, opening(), SOURCE, WORKER, [])
            grant = Grant(assignment=Assignment.for_wake(launch, wake))
            right = Consumed(member=WORKER.name, assignment=grant.assignment)
            async with remote_turn(tmp_path, worker, launch, wake) as proxy:
                first = await proxy.handle(grant)
                proxy.granted = False
                retry = await proxy.handle(grant)
                proxy.cancel(wake.task_id)
                await proxy.finished.wait()
            view = await worker.history.lookup(wake.task_id)
            assert first.ok and retry.ok
            assert view.task.consumed == {right.key}
            assert view.task.issued == {right.key}
            assert not await worker.consume(right, lambda: True)
            other = Consumed(
                member=WORKER.name,
                assignment=Assignment.for_wake(uuid7(), wake),
            )
            assert not await worker.consume(other, lambda: True)

    async def test_redelivered_wake_recovers_the_issued_grant(
        self, jetstream: OpenJetStream, tmp_path: Path
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with guards(jetstream) as (host, worker):
            host.roster = worker.roster = roster
            request = opening()
            sent = await host.reserve(request, SOURCE, lambda: True)
            assert isinstance(sent, Reserved)
            await host.confirm(sent.envelope, request, SOURCE, False)
            wake = await worker.admit(
                incoming(sent.envelope), WORKER, lambda: True, wake=True
            )
            assert isinstance(wake, Received)
            grant = Grant(assignment=Assignment.for_wake(launch, wake))
            async with remote_turn(tmp_path, worker, launch, wake) as proxy:
                first = await proxy.handle(grant)
                proxy.cancel(wake.task_id)
                await proxy.finished.wait()
            worker.authorities[WORKER.name].connected = None
            later = await worker.admit(
                incoming(sent.envelope, 2), WORKER, lambda: True, wake=True
            )
            assert isinstance(later, Received)
            right = Consumed(
                member=WORKER.name, assignment=Assignment.for_wake(launch, later)
            )
            later_root = tmp_path / "later"
            later_root.mkdir()
            async with remote_turn(later_root, worker, launch, later) as proxy:
                second = await proxy.handle(
                    Grant(assignment=Assignment.for_wake(launch, later))
                )
                proxy.cancel(later.task_id)
                await proxy.finished.wait()
            view = await worker.history.lookup(wake.task_id)
            assert first.ok and second.ok
            assert later.delivery_attempt == 2
            assert view.task.issued == {right.key}
            assert not await worker.consume(right, lambda: True)

    async def test_lost_confirm_retry_returns_the_approved_decision(
        self, jetstream: OpenJetStream, tmp_path: Path
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with guards(jetstream) as (sender, guard):
            sender.roster = guard.roster = roster
            wake = await transfer(sender, guard, opening(), SOURCE, WORKER, [])
            authority = worker_authority(launch, wake)
            guard.authorities[WORKER.name] = authority
            guard.remotes[WORKER.name] = (SOURCE.name, "alpha", "beta", "owner")
            chat = LocalChat()
            approvals = Approvals(chat, "owner", guard.approval_window, guard=guard)
            approvals.open(wake.task_id, "thread")

            async def receive(_request: object) -> Result:
                return await asyncio.get_running_loop().create_future()

            async with hub(tmp_path) as (left, right), asyncio.TaskGroup() as group:
                route = binding("owner", WORKER)
                owner = Session(left, route, receive)
                peer = Session(right, route, receive)

                async def listen() -> None:
                    async with peer.open(worker=True):
                        await peer.closed.wait()

                group.create_task(listen())
                async with owner.open():
                    authority.connected = owner.live
                    consent = OwnerConsent(owner, guard, authority, approvals)
                    assert consent.store
                    await consent.store.purge()
                    proposal = Proposal(
                        conversation_id=wake.conversation_id,
                        in_reply_to=wake.id,
                        delivery_attempt=wake.delivery_attempt,
                        operation_id=uuid7(),
                        action="run",
                        target="tests",
                        reason="verify",
                    )
                    request = ConsentRequest(
                        assignment=Assignment.for_wake(launch, wake),
                        proposal=proposal,
                        native=False,
                    )
                    async with asyncio.TaskGroup() as asking:
                        pending = asking.create_task(
                            consent.decide(request, wake, lambda: True)
                        )
                        thread, card, post = await chat.posts.get()
                        approvals.decide(
                            Decision("owner", thread, post.id, card.token, True)
                        )
                    confirm = request.model_copy(update={"confirm": Verdict.APPROVED})
                    first = await consent.decide(confirm, wake, lambda: True)
                    retry = await consent.decide(confirm, wake, lambda: True)
                    view = await guard.history.lookup(wake.task_id)
                    consumed = Consumed.approval(
                        WORKER.name, request.assignment, proposal, "owner"
                    )
                    assert pending.result().ok
                    assert first.ok and retry.ok
                    assert first.decision == retry.decision == Verdict.APPROVED
                    assert view.task.consumed == {consumed.key}

    async def test_pending_reply_cannot_consume_a_grant(
        self, jetstream: OpenJetStream
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with guards(jetstream) as (host, worker):
            host.roster = worker.roster = roster
            wake = await transfer(host, worker, opening(), SOURCE, WORKER, [])
            reserved = await worker.reserve(
                reply(wake, Kind.UPDATE),
                WORKER,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            right = Consumed(
                member=WORKER.name, assignment=Assignment.for_wake(launch, wake)
            )
            assert isinstance(reserved, Reserved)
            assert not await worker.consume(right, lambda: True)

    async def test_superseded_wake_cannot_consume_a_grant(
        self, jetstream: OpenJetStream
    ) -> None:
        launch = uuid7()
        roster = {SOURCE.name: uuid7(), WORKER.name: launch}
        async with guards(jetstream) as (host, worker):
            host.roster = worker.roster = roster
            first = await transfer(host, worker, opening(), SOURCE, WORKER, [])
            question = await transfer(
                worker, host, reply(first, Kind.QUESTION), WORKER, SOURCE, []
            )
            await transfer(
                host, worker, reply(question, Kind.ANSWER), SOURCE, WORKER, []
            )
            right = Consumed(
                member=WORKER.name, assignment=Assignment.for_wake(launch, first)
            )
            assert not await worker.consume(right, lambda: True)

    async def test_unsent_reply_keeps_the_admit_binding(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer
    ) -> None:
        launch = uuid7()
        subject = "jobs.review"
        sender = SpawnContract(SOURCE.name, can_talk_to=[subject, WORKER.name])
        worker_contract = SpawnContract(
            WORKER.name, listen_to=[subject], can_talk_to=[SOURCE.name]
        )
        async with guards(jetstream) as (reader, recipient):
            recipient.authorities[WORKER.name] = worker_authority(launch)
            request = opening()
            request.target = subject
            sending = agent_link(reader, sender)
            inbox = await recipient.history.stream.connection.subscribe(subject)
            await recipient.history.stream.connection.flush()
            await sending.send(request)
            delivery = agent_link(recipient, worker_contract).decode(
                await inbox.next(HUNG_TEST_GUARD)
            )
            wake = await recipient.admit(
                delivery, worker_contract, lambda: True, wake=True
            )
            question = await transfer(
                recipient,
                reader,
                reply(wake, Kind.QUESTION),
                worker_contract,
                sender,
                [],
            )
            answer = reply(question, Kind.ANSWER)
            async with gated_guard(
                jetstream_server, reader.history.stream.subjects
            ) as (guard, gate):
                guard.clock = reader.clock
                pending = asyncio.create_task(
                    guard.reserve(
                        answer, sender, lambda: True, attempt=question.delivery_attempt
                    )
                )
                release = await gate.attempts.get()
                guard.authorities[SOURCE.name] = worker_authority(uuid7())
                guard.authorities[SOURCE.name].ready = False
                release.set()
                (await gate.attempts.get()).set()
                await pending
            after = (await reader.history.lookup(wake.task_id)).task
            granted = await recipient.consume(
                Consumed(
                    member=WORKER.name, assignment=Assignment.for_wake(launch, wake)
                ),
                lambda: True,
            )
            rebound = uuid7()
            recipient.authorities[WORKER.name] = worker_authority(rebound)
            retry = await reader.reserve(
                answer, sender, lambda: True, attempt=question.delivery_attempt
            )
            view = await reader.history.lookup(wake.task_id)
            assert after.bindings[WORKER.name] == launch
            assert granted
            assert isinstance(retry, Reserved)
            assert view.task.bindings[WORKER.name] == launch

    async def test_exhausted_wake_can_reserve_replace(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, manager):
            launch = uuid7()
            host.authorities[WORKER.name] = worker_authority(launch)
            manager.authorities[WORKER.name] = worker_authority(launch)
            wake = await transfer(
                host, manager, opening(Budget(turns=1)), SOURCE, WORKER, []
            )
            reserved = await Reservation(
                manager,
                launch,
                wake,
                Manage(
                    id=1,
                    action=Action.REPLACE,
                    arguments=ReplaceAgent(
                        conversation_id=wake.conversation_id,
                        in_reply_to=wake.id,
                        delivery_attempt=wake.delivery_attempt,
                        operation_id=uuid7(),
                        launch_id=uuid7(),
                    ),
                ),
                lambda: True,
                WORKER.name,
            ).reserve(5)
            view = await manager.history.lookup(wake.task_id)
            assert reserved is None
            assert view.task.turns_exhausted
            assert {record.action for record in view.task.mutations.values()} == {
                Action.REPLACE
            }

    async def test_declared_task_can_reserve_stop(
        self, jetstream: OpenJetStream
    ) -> None:
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (host, manager):
            host.roster = manager.roster = roster
            manager.authorities[WORKER.name] = worker_authority(roster[WORKER.name])
            wake = await transfer(host, manager, opening(), SOURCE, WORKER, [])
            reserved = await Reservation(
                manager,
                roster[WORKER.name],
                wake,
                Manage(
                    id=1,
                    action=Action.STOP,
                    arguments=StopAgent(
                        conversation_id=wake.conversation_id,
                        in_reply_to=wake.id,
                        delivery_attempt=wake.delivery_attempt,
                        operation_id=uuid7(),
                        launch_id=roster[WORKER.name],
                    ),
                ),
                lambda: True,
                WORKER.name,
            ).reserve(5)
            view = await manager.history.lookup(wake.task_id)
            assert reserved is None
            assert {record.action for record in view.task.mutations.values()} == {
                Action.STOP
            }

    async def test_rosterless_guard_cannot_use_a_declared_task(
        self, jetstream: OpenJetStream
    ) -> None:
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        async with guards(jetstream) as (host, reader):
            host.roster = roster
            wake = await transfer(host, host, opening(), SOURCE, WORKER, [])
            reader.roster = None
            right = Consumed(
                member=WORKER.name,
                assignment=Assignment.for_wake(roster[WORKER.name], wake),
            )
            refused = await reader.reserve(
                reply(wake, Kind.RESULT),
                WORKER,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            assert_refused(refused.receipt, Reason.PERMISSION)
            assert not await reader.consume(right, lambda: True)

    async def test_overlapping_guarded_approval_is_unavailable(
        self, jetstream: OpenJetStream
    ) -> None:
        async with (
            guards(jetstream) as (host, _reader),
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            launch = uuid7()
            authority = worker_authority(launch)
            host.authorities[WORKER.name] = authority
            wake = await transfer(host, host, opening(), SOURCE, WORKER, [])
            proposal = Proposal(
                conversation_id=wake.conversation_id,
                in_reply_to=wake.id,
                delivery_attempt=wake.delivery_attempt,
                operation_id=uuid7(),
                action="run",
                target="tests",
                reason="verify",
            )
            chat = LocalChat()
            approvals = Approvals(chat, "owner", host.approval_window, guard=host)
            approvals.open(wake.task_id, "thread")
            async with asyncio.TaskGroup() as group:
                first = group.create_task(
                    approvals.request(
                        WORKER.name, authority, proposal, wake, lambda: True
                    )
                )
                thread, card, post = await chat.posts.get()
                second = await approvals.request(
                    WORKER.name, authority, proposal, wake, lambda: True
                )
                assert approvals.decide(
                    Decision("owner", thread, post.id, card.token, True)
                )
            assert first.result() == Verdict.APPROVED
            assert second == Verdict.UNAVAILABLE

    async def test_full_history_pauses_on_finish(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream, capacity=4096) as (host, manager):
            launch = uuid7()
            host.authorities[WORKER.name] = worker_authority(launch)
            manager.authorities[WORKER.name] = worker_authority(launch)
            wake = await transfer(host, manager, opening(), SOURCE, WORKER, [])
            reservation = creation(manager, launch, wake, "one")
            assert await reservation.reserve(5) is None
            with pytest.raises(StreamFull):
                await reservation.finish(
                    reservation.outcome.model_copy(
                        update={"result": ManagementStatus.DENIED}
                    )
                )
            assert manager.paused
