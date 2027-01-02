"""Only admitted work starts, and the final two workers may still return results."""

from __future__ import annotations

import asyncio
from uuid import uuid7

import pytest

from tachles.bridge.errors import SendUnconfirmed
from tachles.broker.server import RunningServer
from tachles.bus.client import _jetstream
from tachles.bus.consumers import add_consumer
from tachles.bus.errors import StreamFull
from tachles.bus.history import TaskStream, grow, provision
from tachles.bus.streams import ensure_stream, publish
from tachles.contract import presets
from tachles.contract.conversation import Budget, Conversation, Kind, Role
from tachles.contract.protocol import (
    Delegation,
    Reason,
    Received,
    Refused,
    StorageRefused,
)
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import MESH_STREAM, TaskSubjects
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.durable import _deliver
from tachles.sidecar.guard import Guard
from tachles.sidecar.management import Authority
from tachles.sidecar.notices import NoticeKind
from tachles.sidecar.retained import History, Unavailable
from tachles.sidecar.state import Duplicate, Reserved
from tachles.sidecar.tasks import Handoff
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    assert_refused,
    core_incoming,
    incoming,
    opening,
    reply,
)
from tests.toolkit.history import (
    HISTORY_BYTES,
    agent_link,
    gated_guard,
    guards,
    transfer,
)
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream


class TestClaims:
    async def test_two_workers_can_return_four_deliveries_without_another_wake(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream, 3) as (host, lead, peer):
            reviewer = SpawnContract("reviewer", can_talk_to=[WORKER.name])
            manager = SpawnContract(
                WORKER.name, can_talk_to=[SOURCE.name, reviewer.name]
            )
            request = opening(Budget(turns=2))
            request.delegates[manager.name] = presets.review()
            starts = []
            with host.waiting(SOURCE.name, request.operation_id, request.operation_id):
                root = await transfer(host, lead, request, SOURCE, manager, starts)
                delegate = reply(root, Delegation(delegate_to=reviewer.name))
                with lead.waiting(manager.name, delegate.operation_id, root.task_id):
                    assignment = await transfer(
                        lead, peer, delegate, manager, reviewer, starts
                    )
                    assert [action.kind for action in assignment.actions] == [
                        Kind.RESULT
                    ]
                    review = await transfer(
                        peer,
                        lead,
                        reply(assignment, Kind.RESULT),
                        reviewer,
                        manager,
                        wake=False,
                    )
                    assert not review.actions
                    assert review.grant is None
                    denied = await lead.reserve(
                        reply(review, Kind.REVISION),
                        manager,
                        lambda: True,
                        attempt=review.delivery_attempt,
                    )
                    assert_refused(denied.receipt, Reason.TURNS)
                    assert (denied.receipt.used, denied.receipt.limit) == (3, 2)
                final = await transfer(
                    lead, host, reply(root, Kind.RESULT), manager, SOURCE, wake=False
                )
            assert starts == [root, assignment]
            assert final.in_reply_to == root.id
            view = await peer.history.lookup(request.operation_id)
            assert view.task.turn_usage == (4, 2)

    async def test_one_return_per_parent_even_if_rules_allow_consecutive_results(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            request = opening(Budget(turns=1))
            request.conversation = Conversation(
                name="reports",
                start=Kind.REQUEST,
                rules={
                    Kind.REQUEST: {Role.RESPONDER: (Kind.RESULT,)},
                    Kind.RESULT: {Role.RESPONDER: (Kind.RESULT, Kind.UPDATE)},
                },
                end=(Kind.UPDATE,),
                limits={Kind.RESULT: 2},
            )
            with host.waiting(SOURCE.name, request.operation_id, request.operation_id):
                parent = await transfer(host, worker, request, SOURCE, WORKER, [])
                result = reply(parent, Kind.RESULT)
                delivered = await transfer(
                    worker, host, result, WORKER, SOURCE, wake=False
                )
                receipt = await worker.reserve(
                    result, WORKER, lambda: True, attempt=parent.delivery_attempt
                )
                assert receipt.receipt.message_id == delivered.id
                assert not receipt.receipt.actions
                extra = await worker.reserve(
                    reply(parent, Kind.RESULT),
                    WORKER,
                    lambda: True,
                    attempt=parent.delivery_attempt,
                )
                assert_refused(extra.receipt, Reason.TURNS)
            assert (
                await host.history.lookup(request.operation_id)
            ).task.turn_usage == (2, 1)

    async def test_a_later_result_cannot_charge_after_the_parent_is_answered(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            request = opening(Budget(turns=2))
            request.conversation = Conversation(
                name="reports",
                start=Kind.REQUEST,
                rules={
                    Kind.REQUEST: {Role.RESPONDER: (Kind.RESULT,)},
                    Kind.RESULT: {Role.RESPONDER: (Kind.RESULT, Kind.UPDATE)},
                },
                end=(Kind.UPDATE,),
                limits={Kind.RESULT: 2},
            )
            parent = await transfer(host, worker, request, SOURCE, WORKER, [])
            first = reply(parent, Kind.RESULT)
            reserved = await worker.reserve(
                first, WORKER, lambda: True, attempt=parent.delivery_attempt
            )
            assert isinstance(reserved, Reserved)
            await worker.confirm(reserved.envelope, first, WORKER, False)
            second = reply(parent, Kind.RESULT)
            extra = await worker.reserve(
                second, WORKER, lambda: True, attempt=parent.delivery_attempt
            )
            assert isinstance(extra, Reserved)
            await worker.confirm(extra.envelope, second, WORKER, False)
            admitted = await host.admit(
                incoming(reserved.envelope), SOURCE, lambda: True, wake=False
            )
            with host.waiting(SOURCE.name, request.operation_id, request.operation_id):
                denied = await host.admit(
                    incoming(extra.envelope), SOURCE, lambda: True, wake=False
                )
            assert isinstance(admitted, Received)
            assert denied == Reason.TURNS
            assert (
                await host.history.lookup(request.operation_id)
            ).task.turn_usage == (2, 2)

    async def test_replay_requires_current_sender_authority(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            authority = Authority(
                frozenset(),
                lambda *_: pytest.fail("unexpected management request"),
                ready=True,
            )
            host.authorities[SOURCE.name] = authority
            request = opening()
            assignment = await transfer(host, worker, request, SOURCE, WORKER, [])
            authority.ready = False
            denied = await host.reserve(request, SOURCE, lambda: True)
            assert_refused(denied.receipt, Reason.PERMISSION)
            assert denied.receipt.trace_id != request.trace_id
            authority.ready = True
            replay = await host.reserve(request, SOURCE, lambda: True)
            assert replay.receipt.message_id == assignment.id

    @pytest.mark.parametrize("turns", [1, 3])
    async def test_competing_fanout_charges_only_distinct_winners(
        self, jetstream: OpenJetStream, turns: int
    ) -> None:
        async with guards(jetstream, 3) as team:
            subject = "jobs.review"
            root = opening(Budget(turns=turns)).model_copy(update={"target": subject})
            sender = SpawnContract(SOURCE.name, can_talk_to=[subject])
            claim = await team[0].reserve(root, sender, lambda: True)
            await team[0].confirm(claim.envelope, root, sender, False)
            workers = [
                SpawnContract(w, listen_to=[subject]) for w in ("one", "two", "three")
            ]
            starts = []
            decisions = await asyncio.gather(
                *(
                    guard.admit(
                        incoming(claim.envelope),
                        worker,
                        lambda: True,
                        wake=True,
                        handoff=Handoff(None, lambda item: starts.append(item) is None),
                    )
                    for guard, worker in zip(team, workers, strict=True)
                )
            )
            assert decisions.count(Reason.TURNS) == 3 - turns
            assert (
                len(starts) == len({item.conversation_id for item in starts}) == turns
            )
            view = await team[0].history.lookup(root.operation_id)
            assert view.task.turn_usage == (turns, turns)

    async def test_failed_handoff_stays_charged_and_newer_delivery_is_free(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            request = opening(Budget(turns=1))
            sent = await a.reserve(request, SOURCE, lambda: True)
            with pytest.raises(InterruptedError):
                await b.admit(
                    incoming(sent.envelope),
                    WORKER,
                    lambda: True,
                    wake=True,
                    handoff=Handoff(None, lambda _: False),
                )
            second = await a.admit(
                incoming(sent.envelope, 2), WORKER, lambda: True, wake=True
            )
            assert isinstance(second, Received) and second.delivery_attempt == 2
            assert (
                await b.admit(incoming(sent.envelope), WORKER, lambda: True, wake=True)
                == Duplicate.STALE
            )
            view = await b.history.lookup(request.operation_id)
            assert view.task.turn_usage == (1, 1)

    async def test_ingress_then_storage_refusal_preserve_both_facts(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            request = opening()
            sent = await a.reserve(request, SOURCE, lambda: True)
            with pytest.raises(SendUnconfirmed):
                await b.reserve(request, SOURCE, lambda: True)
            bus = a.history.stream.connection
            await ensure_stream(
                bus, ["agent"], len(sent.payload), timeout=HUNG_TEST_GUARD
            )
            await add_consumer(
                bus, MESH_STREAM, WORKER.name, WORKER.subject, timeout=HUNG_TEST_GUARD
            )
            listener = await bus.subscribe(WORKER.subject)
            await bus.flush()
            with pytest.raises(StreamFull):
                await publish(
                    bus, WORKER.subject, sent.payload, timeout=HUNG_TEST_GUARD
                )
            received = agent_link(b, WORKER).decode(
                await listener.next(HUNG_TEST_GUARD)
            )
            assert received
            delivered = await b.admit(received, WORKER, lambda: True, wake=True)
            assert isinstance(delivered, Received)
            refusal = await a.confirm(sent.envelope, request, SOURCE, True)
            assert (
                isinstance(refusal, StorageRefused)
                and refusal.message_id == delivered.id
            )
            assert await b.reserve(request, SOURCE, lambda: True) == refusal
            changed = request.model_copy(update={"payload": "different"})
            assert_refused(
                (await b.reserve(changed, SOURCE, lambda: True)).receipt,
                Reason.CONFLICT,
            )
            assert (
                await a.admit(received, WORKER, lambda: True, wake=True)
                == Duplicate.COPY
            )

    async def test_storage_refusal_then_ingress_preserve_both_facts(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            request = opening()
            sent = await a.reserve(request, SOURCE, lambda: True)
            with pytest.raises(SendUnconfirmed):
                await b.reserve(request, SOURCE, lambda: True)
            bus = a.history.stream.connection
            await ensure_stream(
                bus, ["agent"], len(sent.payload), timeout=HUNG_TEST_GUARD
            )
            await add_consumer(
                bus, MESH_STREAM, WORKER.name, WORKER.subject, timeout=HUNG_TEST_GUARD
            )
            listener = await bus.subscribe(WORKER.subject)
            await bus.flush()
            with pytest.raises(StreamFull):
                await publish(
                    bus, WORKER.subject, sent.payload, timeout=HUNG_TEST_GUARD
                )
            received = agent_link(b, WORKER).decode(
                await listener.next(HUNG_TEST_GUARD)
            )
            assert received
            refused = await a.confirm(sent.envelope, request, SOURCE, True)
            assert isinstance(refused, StorageRefused)
            delivered = await b.admit(received, WORKER, lambda: True, wake=True)
            assert isinstance(delivered, Received)
            assert refused.message_id == delivered.id
            assert await b.reserve(request, SOURCE, lambda: True) == refused
            changed = request.model_copy(update={"payload": "different"})
            assert_refused(
                (await b.reserve(changed, SOURCE, lambda: True)).receipt,
                Reason.CONFLICT,
            )
            assert (
                await a.admit(received, WORKER, lambda: True, wake=True)
                == Duplicate.COPY
            )

    async def test_last_attempt_with_no_history_remains_pending_and_reports_once(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            settings = SidecarSettings(max_deliver=1)
            bus = a.history.stream.connection
            await ensure_stream(
                bus, ["agent"], settings.stream_max_bytes, timeout=HUNG_TEST_GUARD
            )
            consumer = await add_consumer(
                bus,
                MESH_STREAM,
                WORKER.name,
                WORKER.subject,
                max_deliver=1,
                timeout=HUNG_TEST_GUARD,
            )
            claim = await a.reserve(opening(), SOURCE, lambda: True)
            await publish(bus, WORKER.subject, claim.payload, timeout=HUNG_TEST_GUARD)
            delivery = await consumer.next(HUNG_TEST_GUARD)
            js = _jetstream(bus, HUNG_TEST_GUARD)
            await js.delete_stream(a.history.stream.subjects.stream)
            link = agent_link(b, SpawnContract(WORKER.name, durable=True))
            notices = []
            async with asyncio.timeout(HUNG_TEST_GUARD), asyncio.TaskGroup() as group:
                group.create_task(
                    _deliver(WORKER.name, delivery, link, settings, notices.append)
                )
                await link.changed.wait()
                assert await link.claim(lambda: True, wake=True) is None
            (notice,) = notices
            assert (notice.kind, notice.consumer, notice.sequence, notice.attempt) == (
                NoticeKind.EXHAUSTED,
                WORKER.name,
                delivery.sequence,
                1,
            )
            info = await js.consumer_info(MESH_STREAM, WORKER.name)
            assert info.num_ack_pending == 1 and info.ack_floor.consumer_seq == 0

    async def test_both_losers_try_again_from_the_same_revision(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer
    ) -> None:
        subjects = TaskSubjects(uuid7())
        async with jetstream() as conn, asyncio.timeout(HUNG_TEST_GUARD):
            stream = TaskStream(conn, subjects, HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            host = Guard(History(stream))
            subject = "jobs.review"
            request = opening().model_copy(update={"target": subject})
            sender = SpawnContract(SOURCE.name, can_talk_to=[subject])
            claim = await host.reserve(request, sender, lambda: True)
            await host.confirm(claim.envelope, request, sender, False)
            async with (
                gated_guard(jetstream_server, subjects) as (a, ga),
                gated_guard(jetstream_server, subjects) as (b, gb),
                gated_guard(jetstream_server, subjects) as (c, gc),
                asyncio.TaskGroup() as jobs,
            ):
                tasks = [
                    jobs.create_task(
                        guard.admit(
                            incoming(claim.envelope),
                            SpawnContract(name, listen_to=[subject]),
                            lambda: True,
                            wake=True,
                        )
                    )
                    for guard, name in zip([a, b, c], ["a", "b", "c"], strict=True)
                ]
                first = [await gate.attempts.get() for gate in (ga, gb, gc)]
                first[0].set()
                assert (await tasks[0]).id == claim.envelope.id
                first[1].set()
                first[2].set()
                left, right = await gb.attempts.get(), await gc.attempts.get()
                left.set()
                assert (await tasks[1]).id == claim.envelope.id
                right.set()
                (await gc.attempts.get()).set()
                assert (await tasks[2]).id == claim.envelope.id
            assert (
                await host.history.lookup(request.operation_id)
            ).task.turn_usage == (3, request.budget.turns)

    async def test_smaller_admission_can_fit_after_another_guard_pauses(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream, capacity=3072) as (a, b):
            request = opening()
            send = await a.reserve(request, SOURCE, lambda: True)
            receipt = await a.confirm(send.envelope, request, SOURCE, False)
            item = incoming(send.envelope)
            with pytest.raises(StreamFull):
                await a.reserve(opening(), SOURCE, lambda: True)
            with pytest.raises(Unavailable):
                await a.admit(item, WORKER, lambda: True, wake=True)
            starts = []
            delivered = await b.admit(
                item,
                WORKER,
                lambda: True,
                wake=True,
                handoff=Handoff(None, lambda message: starts.append(message) is None),
            )
            assert isinstance(delivered, Received)
            with pytest.raises(StreamFull):
                await b.reserve(opening(), SOURCE, lambda: True)
            assert a.paused and b.paused
            await grow(a.history.stream, HISTORY_BYTES)
            await a.resume()
            await b.resume()
            assert await b.reserve(request, SOURCE, lambda: True) == receipt
            assert (
                await a.admit(item, WORKER, lambda: True, wake=True) == Duplicate.STALE
            )
            assert starts == [delivered]

    async def test_full_history_pauses_intake_but_preserves_a_known_outcome(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream, capacity=4096) as (a, b):
            request = opening()
            starts = []
            assignment = await transfer(a, b, request, SOURCE, WORKER, starts)
            result = reply(assignment, Kind.RESULT)
            submitted = await b.reserve(
                result, WORKER, lambda: True, attempt=assignment.delivery_attempt
            )
            stream = a.history.stream
            listener = await stream.connection.subscribe(SOURCE.subject)
            await stream.connection.flush()
            await b.history.stream.connection.publish(SOURCE.subject, submitted.payload)
            await b.history.stream.connection.flush()
            assert (await listener.next(HUNG_TEST_GUARD)).payload == submitted.payload
            with pytest.raises(StreamFull):
                await b.confirm(submitted.envelope, result, WORKER, False)
            with pytest.raises(Unavailable):
                await b.reserve(opening(), SOURCE, lambda: True)
            with pytest.raises(StreamFull):
                await a.reserve(opening(), SOURCE, lambda: True)
            assert a.paused and b.paused
            with pytest.raises(SendUnconfirmed):
                await a.reserve(
                    result, WORKER, lambda: True, attempt=assignment.delivery_attempt
                )
            await grow(stream, 16384)
            await a.resume()
            await b.resume()
            receipt = await a.confirm(submitted.envelope, result, WORKER, False)
            after = await stream.position()
            assert await b.confirm(submitted.envelope, result, WORKER, False) == receipt
            assert (
                await b.reserve(
                    result, WORKER, lambda: True, attempt=assignment.delivery_attempt
                )
                == receipt
            )
            assert await stream.position() == after
            assert starts == [assignment]

    async def test_matching_waiter_receives_a_post_budget_result(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            request = opening(Budget(turns=1))
            parent = await transfer(host, worker, request, SOURCE, WORKER, [])
            result = reply(parent, Kind.RESULT)
            reserved = await worker.reserve(
                result, WORKER, lambda: True, attempt=parent.delivery_attempt
            )
            await worker.confirm(reserved.envelope, result, WORKER, False)
            link = agent_link(host, SOURCE)
            item = core_incoming(reserved.envelope)
            assert link.offer(item)
            assert await link.claim(lambda: True, wake=True) is None
            async with link.awaiting_reply(parent.id):
                delivered = await link.claim(lambda: True, wake=False, item=item)
            assert isinstance(delivered, Received)
            assert delivered.id == reserved.envelope.id

    async def test_core_retry_starts_a_charged_failed_admission(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            request = opening(Budget(turns=2))
            sent = await host.reserve(request, SOURCE, lambda: True)
            await host.confirm(sent.envelope, request, SOURCE, False)
            link = agent_link(worker, WORKER)
            item = core_incoming(sent.envelope)
            assert link.offer(item)
            starts = []
            assert (
                await link.claim(
                    lambda: True,
                    wake=True,
                    handoff=Handoff(None, lambda _: False),
                )
                is None
            )
            delivered = await link.claim(
                lambda: True,
                wake=True,
                handoff=Handoff(None, lambda message: starts.append(message) is None),
            )
            assert isinstance(delivered, Received)
            assert starts == [delivered]
            view = await worker.history.lookup(request.operation_id)
            assert view.task.turn_usage == (1, 2)

    async def test_paused_core_intake_stays_pending_until_resume(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream, capacity=3072) as (host, worker):
            request = opening()
            sent = await host.reserve(request, SOURCE, lambda: True)
            await host.confirm(sent.envelope, request, SOURCE, False)
            with pytest.raises(StreamFull):
                await worker.reserve(opening(), SOURCE, lambda: True)
            link = agent_link(worker, WORKER)
            item = core_incoming(sent.envelope)
            assert link.offer(item)
            assert await link.claim(lambda: True, wake=True) is None
            await grow(host.history.stream, HISTORY_BYTES)
            await worker.resume()
            delivered = await link.claim(lambda: True, wake=True)
            assert isinstance(delivered, Received)

    async def test_kind_refusal_keeps_the_remaining_actions(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            request = opening()
            parent = await transfer(host, worker, request, SOURCE, WORKER, [])
            denied = await worker.reserve(
                reply(parent, Kind.ACCEPT),
                WORKER,
                lambda: True,
                attempt=parent.delivery_attempt,
            )
            assert isinstance(denied.receipt, Refused)
            assert denied.receipt.code == Reason.KIND
            assert [action.kind for action in denied.receipt.actions] == [
                Kind.QUESTION,
                Kind.UPDATE,
                Kind.RESULT,
            ]

    async def test_stale_attempt_cannot_reserve_a_result(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            request = opening(Budget(turns=2))
            sent = await host.reserve(request, SOURCE, lambda: True)
            await host.confirm(sent.envelope, request, SOURCE, False)
            first = await worker.admit(
                incoming(sent.envelope, 1), WORKER, lambda: True, wake=True
            )
            second = await host.admit(
                incoming(sent.envelope, 2), WORKER, lambda: True, wake=True
            )
            assert isinstance(first, Received) and isinstance(second, Received)
            stale = await worker.reserve(
                reply(first, Kind.RESULT),
                WORKER,
                lambda: True,
                attempt=first.delivery_attempt,
            )
            assert_refused(stale.receipt, Reason.CONFLICT)
            current = await worker.reserve(
                reply(second, Kind.RESULT),
                WORKER,
                lambda: True,
                attempt=second.delivery_attempt,
            )
            assert current.envelope.in_reply_to == second.id

    async def test_cached_task_cannot_alter_replayed_decisions(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            request = opening()
            parent = await transfer(host, worker, request, SOURCE, WORKER, [])
            cached = host.history.cached(request.operation_id)
            assert cached is not None
            cached.sealed = True
            view = await host.history.lookup(request.operation_id)
            other = await worker.history.lookup(request.operation_id)
            assert not view.task.sealed and not other.task.sealed
            result = reply(parent, Kind.RESULT)
            reserved = await worker.reserve(
                result, WORKER, lambda: True, attempt=parent.delivery_attempt
            )
            await worker.confirm(reserved.envelope, result, WORKER, False)
            delivered = await host.admit(
                incoming(reserved.envelope), SOURCE, lambda: True, wake=True
            )
            assert isinstance(delivered, Received)

    async def test_send_and_listen_outside_the_contract_are_refused(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            stranger = SpawnContract("stranger", can_talk_to=["other.peer"])
            denied = await host.reserve(opening(), stranger, lambda: True)
            assert_refused(denied.receipt, Reason.PERMISSION)
            subject = "jobs.review"
            request = opening().model_copy(update={"target": subject})
            sender = SpawnContract(SOURCE.name, can_talk_to=[subject])
            sent = await host.reserve(request, sender, lambda: True)
            await host.confirm(sent.envelope, request, sender, False)
            outsider = SpawnContract(WORKER.name, listen_to=["other.subject"])
            assert (
                await worker.admit(
                    incoming(sent.envelope), outsider, lambda: True, wake=True
                )
                == Reason.PERMISSION
            )

    async def test_unavailable_history_before_the_last_attempt_stays_pending(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            settings = SidecarSettings(max_deliver=2)
            bus = a.history.stream.connection
            await ensure_stream(
                bus, ["agent"], settings.stream_max_bytes, timeout=HUNG_TEST_GUARD
            )
            consumer = await add_consumer(
                bus,
                MESH_STREAM,
                WORKER.name,
                WORKER.subject,
                max_deliver=2,
                timeout=HUNG_TEST_GUARD,
            )
            claim = await a.reserve(opening(), SOURCE, lambda: True)
            await publish(bus, WORKER.subject, claim.payload, timeout=HUNG_TEST_GUARD)
            delivery = await consumer.next(HUNG_TEST_GUARD)
            js = _jetstream(bus, HUNG_TEST_GUARD)
            await js.delete_stream(a.history.stream.subjects.stream)
            link = agent_link(b, SpawnContract(WORKER.name, durable=True))
            notices = []
            async with asyncio.timeout(HUNG_TEST_GUARD), asyncio.TaskGroup() as group:
                group.create_task(
                    _deliver(WORKER.name, delivery, link, settings, notices.append)
                )
                await link.changed.wait()
                assert await link.claim(lambda: True, wake=True) is None
            assert notices == []
            info = await js.consumer_info(MESH_STREAM, WORKER.name)
            assert info.num_ack_pending == 1

    async def test_two_guards_admit_one_copy_of_the_same_envelope(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (a, b):
            request = opening(Budget(turns=2))
            sent = await a.reserve(request, SOURCE, lambda: True)
            await a.confirm(sent.envelope, request, SOURCE, False)
            starts = []
            decisions = await asyncio.gather(
                a.admit(
                    incoming(sent.envelope),
                    WORKER,
                    lambda: True,
                    wake=True,
                    handoff=Handoff(None, lambda item: starts.append(item) is None),
                ),
                b.admit(
                    incoming(sent.envelope),
                    WORKER,
                    lambda: True,
                    wake=True,
                    handoff=Handoff(None, lambda item: starts.append(item) is None),
                ),
            )
            assert decisions.count(Duplicate.STALE) == 1
            assert sum(isinstance(item, Received) for item in decisions) == 1
            assert len(starts) == 1
            view = await a.history.lookup(request.operation_id)
            assert view.task.turn_usage == (1, 2)

    async def test_withdrawn_eligibility_charges_without_starting(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer
    ) -> None:
        subjects = TaskSubjects(uuid7())
        async with jetstream() as conn, asyncio.timeout(HUNG_TEST_GUARD):
            stream = TaskStream(conn, subjects, HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            host = Guard(History(stream))
            request = opening()
            sent = await host.reserve(request, SOURCE, lambda: True)
            await host.confirm(sent.envelope, request, SOURCE, False)
            starts = []
            live = [True]
            async with gated_guard(jetstream_server, subjects) as (guard, gate):
                task = asyncio.create_task(
                    guard.admit(
                        incoming(sent.envelope),
                        WORKER,
                        lambda: live[0],
                        wake=True,
                        handoff=Handoff(None, lambda item: starts.append(item) is None),
                    )
                )
                release = await gate.attempts.get()
                live[0] = False
                release.set()
                with pytest.raises(InterruptedError):
                    await task
            view = await host.history.lookup(request.operation_id)
            assert view.task.turn_usage == (1, request.budget.turns)
            assert starts == []
