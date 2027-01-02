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
from tachles.contract.protocol import Delegation, Reason, Received, StorageRefused
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import MESH_STREAM, TaskSubjects
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.durable import _deliver
from tachles.sidecar.guard import Guard
from tachles.sidecar.management import Authority
from tachles.sidecar.notices import NoticeKind
from tachles.sidecar.retained import History, Unavailable
from tachles.sidecar.state import Duplicate
from tachles.sidecar.tasks import Handoff
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    assert_refused,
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
            with host.waiting(SOURCE.name, request.operation_id):
                root = await transfer(host, lead, request, SOURCE, manager, starts)
                delegate = reply(root, Delegation(delegate_to=reviewer.name))
                with lead.waiting(manager.name, delegate.operation_id):
                    assignment = await transfer(
                        lead, peer, delegate, manager, reviewer, starts
                    )
                    assert [action.kind for action in assignment.actions] == [
                        Kind.RESULT
                    ]
                    review = await transfer(
                        peer, lead, reply(assignment, Kind.RESULT), reviewer, manager
                    )
                    assert not review.actions
                    denied = await lead.reserve(
                        reply(review, Kind.REVISION), manager, lambda: True
                    )
                    assert_refused(denied.receipt, Reason.TURNS)
                    assert (denied.receipt.used, denied.receipt.limit) == (3, 2)
                final = await transfer(
                    lead, host, reply(root, Kind.RESULT), manager, SOURCE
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
            with host.waiting(SOURCE.name, request.operation_id):
                parent = await transfer(host, worker, request, SOURCE, WORKER, [])
                result = reply(parent, Kind.RESULT)
                delivered = await transfer(worker, host, result, WORKER, SOURCE)
                receipt = await worker.reserve(result, WORKER, lambda: True)
                assert receipt.receipt.message_id == delivered.id
                assert not receipt.receipt.actions
                extra = await worker.reserve(
                    reply(parent, Kind.RESULT), WORKER, lambda: True
                )
                assert_refused(extra.receipt, Reason.TURNS)
            assert (
                await host.history.lookup(request.operation_id)
            ).task.turn_usage == (2, 1)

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

    @pytest.mark.parametrize("refusal_first", [False, True])
    async def test_ingress_and_storage_refusal_preserve_both_facts(
        self, jetstream: OpenJetStream, refusal_first: bool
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
            if refusal_first:
                await a.confirm(sent.envelope, request, SOURCE, True)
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
            submitted = await b.reserve(result, WORKER, lambda: True)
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
                await a.reserve(result, WORKER, lambda: True)
            await grow(stream, 16384)
            await a.resume()
            await b.resume()
            receipt = await a.confirm(submitted.envelope, result, WORKER, False)
            after = await stream.position()
            assert await b.confirm(submitted.envelope, result, WORKER, False) == receipt
            assert await b.reserve(result, WORKER, lambda: True) == receipt
            assert await stream.position() == after
            assert starts == [assignment]
