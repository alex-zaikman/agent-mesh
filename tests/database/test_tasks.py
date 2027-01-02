"""Reconcile reservations, publication evidence and logical admissions across restarts."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid7

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from tachles.bridge.errors import BridgeClosed, SendUnconfirmed
from tachles.contract import presets
from tachles.contract.conversation import Budget, Conversation, Kind, Role, Status
from tachles.contract.envelope import MAX_ENVELOPE_BYTES, encode_envelope
from tachles.contract.errors import ProtocolError
from tachles.contract.protocol import Delegation, Reason, Received, SendReceipt, Sent
from tachles.contract.spawn import SpawnContract
from tachles.database.tasks import JournalUnavailable
from tachles.database.tasks import Kind as EntryKind
from tachles.sidecar.reservation import WAKE_CONTEXT_ALLOWANCE
from tachles.sidecar.tasks import Preparation, open_tasks
from tests.toolkit.clock import Clock, EpochClock
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    PublicationAttempt,
    assert_expired_delivery,
    assert_refused,
    assert_replayed,
    checked_owner,
    confirm_publication,
    disconnect_on_withdrawal,
    incoming,
    observe_publication,
    opening,
    play,
    refuse_journal_updates,
    reply,
    reserve,
    retiring_sender,
)
from tests.toolkit.journal import cancel_at_failed_read, conflict, disk


class TestTasks:
    async def test_redelivery_requires_a_consumer_on_restore(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, opening())
            for attempt in (1, 2):
                result = await owner.admit(
                    incoming(message, attempt), WORKER, lambda: True, wake=True
                )
                assert isinstance(result, Received)
        with disk(tmp_path) as db:
            changed = db.execute(
                "UPDATE task_entries SET data=json_set(data,'$.change.delivery.consumer',NULL) WHERE kind=?",
                (EntryKind.ADMIT,),
            )
            assert changed.rowcount == 2
        with pytest.raises(JournalUnavailable):
            async with open_tasks(tmp_path):
                pytest.fail("restored a redelivery without a consumer")

    async def test_cancelled_expiry_lookup_can_retry_opening(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            request = opening()
            with pytest.raises(asyncio.CancelledError):
                await cancel_at_failed_read(owner, reserve(owner, request))
            assert (await reserve(owner, request)).task_id == request.operation_id

    async def test_cancelled_reload_can_retry_admission(self, tmp_path: Path) -> None:
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, opening())
            conflict(tmp_path, message.task_id)
            item = incoming(message)
            with pytest.raises(asyncio.CancelledError):
                await cancel_at_failed_read(
                    owner, owner.admit(item, WORKER, lambda: True, wake=True)
                )
            delivered = await owner.admit(item, WORKER, lambda: True, wake=True)
            assert isinstance(delivered, Received)
            assert delivered.id == message.id

    async def test_preparation_confirms_lost_flush_without_charging_or_claiming(
        self, tmp_path: Path
    ) -> None:
        root = opening()
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, root)
            result = await owner.admit(
                incoming(message), WORKER, lambda: True, wake=True, prepare=True
            )
            assert isinstance(result, Preparation)
        async with open_tasks(tmp_path) as restarted:
            replay = await restarted.reserve(root, SOURCE, lambda: True)
            assert replay.receipt.message_id == message.id
            parent = await restarted.admit(
                incoming(message), WORKER, lambda: True, wake=True
            )
            assert (parent.id, parent.delivery_attempt) == (message.id, 1)

    async def test_preparation_persists_confirmation_after_transient_write_failure(
        self, tmp_path: Path
    ) -> None:
        root = opening()
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, root)
            with refuse_journal_updates(tmp_path), pytest.raises(JournalUnavailable):
                await confirm_publication(owner, root, message)
            await owner.admit(
                incoming(message), WORKER, lambda: True, wake=True, prepare=True
            )
            # Inspect disk before a graceful shutdown can flush dirty tasks.
            async with open_tasks(tmp_path) as restored:
                replay = await restored.reserve(root, SOURCE, lambda: True)
                assert replay.receipt.message_id == message.id

    @pytest.mark.parametrize("failure", [confirm_publication, observe_publication])
    async def test_replay_requires_durable_evidence_after_a_write_failure(
        self, tmp_path: Path, failure: PublicationAttempt
    ) -> None:
        root = opening()
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, root)
            with refuse_journal_updates(tmp_path):
                with pytest.raises(JournalUnavailable):
                    await failure(owner, root, message)
                with pytest.raises(SendUnconfirmed):
                    await owner.reserve(root, SOURCE, lambda: True)
            recovered = await owner.reserve(root, SOURCE, lambda: True)
            assert recovered.receipt.message_id == message.id

        async with open_tasks(tmp_path) as restored:
            assert await restored.reserve(root, SOURCE, lambda: True) == recovered
            parent = await restored.admit(
                incoming(message, 2), WORKER, lambda: True, wake=True
            )
            assert (parent.id, parent.status) == (message.id, Status.READY)

    async def test_early_ingress_preserves_the_published_transition(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="tachles.sidecar.tasks")
        async with open_tasks() as owner:
            root = incoming(await reserve(owner, opening()))
            parent = await owner.admit(root, WORKER, lambda: True, wake=True)
            request = reply(parent, Kind.RESULT)
            result = await reserve(owner, request)
            await owner.admit(incoming(result), SOURCE, lambda: True, wake=True)
            await owner.confirm(result, request, WORKER, False)
        assert [
            (record.previous, record.kind)
            for record in caplog.records
            if record.msg == "conversation decision" and record.outcome == "published"
        ] == [(Kind.REQUEST, Kind.RESULT)]

    async def test_restore_distinguishes_reordered_grants_from_changed_authority(
        self, tmp_path: Path
    ) -> None:
        grants = {SOURCE.name: presets.notification(), WORKER.name: presets.review()}
        root = opening(Budget(turns=2)).model_copy(update={"delegates": grants})
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, root)
            parent = await owner.admit(
                incoming(message), WORKER, lambda: True, wake=True
            )

        async with open_tasks(tmp_path) as owner:
            changed_review = grants[WORKER.name].model_dump()
            changed_review["rules"][Kind.RESULT][Role.REQUESTER] = (
                Kind.REVISION,
                Kind.ACCEPT,
            )
            reordered = Conversation.model_validate(changed_review)
            for change in (
                {"payload": "changed"},
                {"delegates": {WORKER.name: grants[WORKER.name]}},
                {"delegates": {**grants, WORKER.name: reordered}},
            ):
                changed = root.model_copy(update=change)
                rejected = await owner.reserve(changed, SOURCE, lambda: True)
                assert rejected.receipt.code == Reason.CONFLICT
            restored = root.model_copy(
                update={
                    "delegates": dict(reversed(grants.items())),
                    "trace_id": uuid7(),
                }
            )
            replay = await owner.reserve(restored, SOURCE, lambda: True)
            assert isinstance(replay.receipt, SendReceipt)
            assert (replay.receipt.message_id, replay.receipt.trace_id) == (
                message.id,
                root.trace_id,
            )
            result = await reserve(owner, reply(parent, Kind.RESULT))
            delivered = await owner.admit(
                incoming(result), SOURCE, lambda: True, wake=True
            )
            assert (delivered.task_id, delivered.status) == (
                root.operation_id,
                Status.CLOSED,
            )

    async def test_old_delivery_and_replay_cannot_reset_clarification_after_restart(
        self, tmp_path: Path
    ) -> None:
        root = opening(Budget(turns=4)).model_copy(
            update={"conversation": presets.collaboration(max_questions=1)}
        )
        async with open_tasks(tmp_path) as owner:
            original = incoming(await reserve(owner, root))
            parent = await owner.admit(original, WORKER, lambda: True, wake=True)
            question = reply(parent, Kind.QUESTION)
            sent = await reserve(owner, question)
            asked = await owner.admit(incoming(sent), SOURCE, lambda: True, wake=True)
            answer = reply(asked, Kind.ANSWER)
            response = (await owner.reserve(answer, SOURCE, lambda: True)).envelope
            current = await owner.admit(
                incoming(response), WORKER, lambda: True, wake=True
            )

        async with open_tasks(tmp_path) as owner:
            original.attempt += 1
            stale = await owner.admit(original, WORKER, lambda: True, wake=True)
            assert (stale.status, stale.actions) == (Status.WAITING, ())
            rejected = await owner.reserve(
                reply(stale, Kind.RESULT), WORKER, lambda: True
            )
            assert isinstance(rejected, Sent)
            assert_refused(rejected.receipt, Reason.UNKNOWN)
            replay = await owner.reserve(question, WORKER, lambda: True)
            assert replay.receipt.message_id == sent.id
            assert (replay.receipt.status, replay.receipt.actions) == (
                Status.WAITING,
                (),
            )
            assert rejected.receipt.actions == ()
            assert [a.kind for a in current.actions] == [Kind.UPDATE, Kind.RESULT]
            denied = await owner.reserve(
                reply(current, Kind.QUESTION), WORKER, lambda: True
            )
            assert (denied.receipt.code, denied.receipt.actions) == (
                Reason.KIND,
                current.actions,
            )
            final = await reserve(owner, reply(current, Kind.RESULT))
            assert (final.hops, final.in_reply_to) == (3, response.id)
            closed = await owner.admit(incoming(final), SOURCE, lambda: True, wake=True)
            assert closed.status == Status.CLOSED

    async def test_late_progress_keeps_the_replacement_workers_parent(
        self, tmp_path: Path
    ) -> None:
        route = "jobs.run"
        source = SpawnContract(SOURCE.name, can_talk_to=[route])
        pool = {
            "can_talk_to": [source.name],
            "listen_to": [route],
            "durable": True,
            "queue_group": "pool",
        }
        worker = SpawnContract(WORKER.name, **pool)
        replacement = SpawnContract("other", **pool)
        async with open_tasks(tmp_path) as owner:
            request = opening().model_copy(update={"target": route})
            item = incoming(
                (await owner.reserve(request, source, lambda: True)).envelope
            )
            item.consumer = item.group = worker.queue_group
            parent = await owner.admit(item, worker, lambda: True, wake=True)
            update = await owner.reserve(reply(parent, "update"), worker, lambda: True)
        async with open_tasks(tmp_path) as owner:
            item.attempt = 2
            retry = await owner.admit(item, replacement, lambda: True, wake=True)
            await owner.admit(
                incoming(update.envelope), source, lambda: True, wake=False
            )
            result = (
                await owner.reserve(reply(retry, "result"), replacement, lambda: True)
            ).envelope
            assert (result.hops, result.in_reply_to, result.conversation_id) == (
                2,
                parent.id,
                parent.conversation_id,
            )

    async def test_pooled_revision_reserves_room_for_the_requester_inbox(self) -> None:
        route = "jobs.run"
        source = SpawnContract("r" * 100, can_talk_to=[route])
        worker = SpawnContract(
            "worker",
            can_talk_to=[source.name],
            listen_to=[route],
            durable=True,
            queue_group="pool",
        )
        endings = tuple(f"choice{i}" + "y" * 54 for i in range(24))
        rules = Conversation(
            name="review",
            start=Kind.REQUEST,
            end=endings,
            rules={
                Kind.REQUEST: {Role.RESPONDER: (Kind.RESULT,)},
                Kind.RESULT: {Role.REQUESTER: (Kind.REVISION,)},
                Kind.REVISION: {Role.RESPONDER: endings},
            },
        )
        request = opening().model_copy(
            update={"requester": source.name, "target": route, "conversation": rules}
        )
        async with open_tasks() as owner:
            item = incoming(
                (await owner.reserve(request, source, lambda: True)).envelope
            )
            item.consumer = item.group = worker.queue_group
            parent = await owner.admit(item, worker, lambda: True, wake=True)
            result = await owner.reserve(
                reply(parent, Kind.RESULT), worker, lambda: True
            )
            draft = await owner.admit(
                incoming(result.envelope), source, lambda: True, wake=True
            )
            revision = reply(draft, Kind.REVISION)
            large = revision.model_copy(
                update={"payload": "x" * (MAX_ENVELOPE_BYTES - 3500)}
            )
            with pytest.raises(ProtocolError, match="delivery limits"):
                await owner.reserve(large, source, lambda: True)
            retry = incoming(
                (await owner.reserve(revision, source, lambda: True)).envelope
            )
            retry.consumer = retry.group = worker.queue_group
            received = await owner.admit(retry, worker, lambda: True, wake=True)
            assert {action.target for action in received.actions} == {source.subject}

    async def test_reserve_accepts_a_payload_that_fits_with_the_largest_grant(
        self,
    ) -> None:
        grant = presets.collaboration()
        grant_bytes = len(grant.model_dump_json().encode())
        held = opening().model_copy(
            update={
                "conversation": presets.notification(),
                "payload": "",
                "delegates": {WORKER.name: grant},
            }
        )
        async with open_tasks() as owner:
            encoded = encode_envelope(await reserve(owner, held))
            room = (
                MAX_ENVELOPE_BYTES - len(encoded) - WAKE_CONTEXT_ALLOWANCE - grant_bytes
            )
            accepted = held.model_copy(
                update={"payload": "x" * room, "operation_id": uuid7()}
            )
            await reserve(owner, accepted)

    async def test_reserve_refuses_a_payload_one_byte_over_the_grant_limit(
        self,
    ) -> None:
        grant = presets.collaboration()
        grant_bytes = len(grant.model_dump_json().encode())
        held = opening().model_copy(
            update={
                "conversation": presets.notification(),
                "payload": "",
                "delegates": {WORKER.name: grant},
            }
        )
        async with open_tasks() as owner:
            encoded = encode_envelope(await reserve(owner, held))
            room = (
                MAX_ENVELOPE_BYTES - len(encoded) - WAKE_CONTEXT_ALLOWANCE - grant_bytes
            )
            refused = held.model_copy(
                update={"payload": "x" * (room + 1), "operation_id": uuid7()}
            )
            with pytest.raises(ProtocolError, match="delivery limits"):
                await reserve(owner, refused)

    async def test_reserve_accepts_the_grant_bytes_when_the_task_holds_no_grant(
        self,
    ) -> None:
        grant = presets.collaboration()
        grant_bytes = len(grant.model_dump_json().encode())
        held = opening().model_copy(
            update={
                "conversation": presets.notification(),
                "payload": "",
                "delegates": {WORKER.name: grant},
            }
        )
        async with open_tasks() as owner:
            encoded = encode_envelope(await reserve(owner, held))
            room = (
                MAX_ENVELOPE_BYTES - len(encoded) - WAKE_CONTEXT_ALLOWANCE - grant_bytes
            )
            without_grant = held.model_copy(
                update={
                    "payload": "x" * (room + grant_bytes),
                    "delegates": {},
                    "operation_id": uuid7(),
                }
            )
            await reserve(owner, without_grant)

    async def test_reserve_accepts_a_payload_that_fits_with_the_largest_of_two_grants(
        self,
    ) -> None:
        small = presets.notification()
        large = presets.collaboration()
        grant_bytes = len(large.model_dump_json().encode())
        held = opening().model_copy(
            update={
                "conversation": presets.notification(),
                "payload": "",
                "delegates": {WORKER.name: large, SOURCE.name: small},
            }
        )
        async with open_tasks() as owner:
            encoded = encode_envelope(await reserve(owner, held))
            room = (
                MAX_ENVELOPE_BYTES - len(encoded) - WAKE_CONTEXT_ALLOWANCE - grant_bytes
            )
            accepted = held.model_copy(
                update={"payload": "x" * room, "operation_id": uuid7()}
            )
            await reserve(owner, accepted)

    async def test_reserve_refuses_a_payload_that_fits_only_the_smaller_grant(
        self,
    ) -> None:
        small = presets.notification()
        large = presets.collaboration()
        small_bytes = len(small.model_dump_json().encode())
        large_bytes = len(large.model_dump_json().encode())
        held = opening().model_copy(
            update={
                "conversation": presets.notification(),
                "payload": "",
                "delegates": {WORKER.name: large, SOURCE.name: small},
            }
        )
        async with open_tasks() as owner:
            encoded = encode_envelope(await reserve(owner, held))
            room = (
                MAX_ENVELOPE_BYTES - len(encoded) - WAKE_CONTEXT_ALLOWANCE - large_bytes
            )
            refused = held.model_copy(
                update={
                    "payload": "x" * (room + (large_bytes - small_bytes)),
                    "operation_id": uuid7(),
                }
            )
            with pytest.raises(ProtocolError, match="delivery limits"):
                await reserve(owner, refused)

    async def test_reserve_bounds_refreshed_actions_on_redelivery(self) -> None:
        endings = tuple(f"finish{i:02d}" + "x" * 56 for i in range(32))
        rules = Conversation(
            name="progress",
            start=Kind.REQUEST,
            rules={
                Kind.REQUEST: {Role.RESPONDER: (Kind.UPDATE,)},
                Kind.UPDATE: {Role.RESPONDER: endings},
            },
            end=endings,
        )
        root = opening().model_copy(update={"conversation": rules})
        async with open_tasks() as owner:
            large = root.model_copy(
                update={"payload": "x" * (MAX_ENVELOPE_BYTES - 2048)}
            )
            with pytest.raises(ProtocolError, match="delivery limits"):
                await reserve(owner, large)
            item = incoming(await reserve(owner, root))
            parent = await owner.admit(item, WORKER, lambda: True, wake=True)
            progress = reply(parent, Kind.UPDATE)
            await owner.confirm(await reserve(owner, progress), progress, WORKER, False)
            item.attempt += 1
            retry = await owner.admit(item, WORKER, lambda: True, wake=True)
            assert tuple(a.kind for a in retry.actions) == endings

    async def test_late_confirmation_keeps_message_id_without_expired_actions(
        self,
    ) -> None:
        clock = Clock(datetime(2026, 1, 1, tzinfo=UTC))
        async with open_tasks(clock=lambda: clock.now.timestamp()) as owner:
            root = opening(Budget(timeout=1))
            item = incoming(await reserve(owner, root))
            parent = await owner.admit(item, WORKER, lambda: True, wake=True)
            progress = reply(parent, Kind.UPDATE)
            message = await reserve(owner, progress)
            clock.now += timedelta(seconds=1)
            sent = await owner.confirm(message, progress, WORKER, False)
            assert (
                sent.receipt.message_id,
                sent.receipt.status,
                sent.receipt.actions,
            ) == (message.id, Status.EXHAUSTED, ())
            refused = await owner.reserve(
                reply(parent, Kind.RESULT), WORKER, lambda: True
            )
            assert_refused(refused.receipt, Reason.EXPIRED)

    async def test_withdrawn_handoff_keeps_publication_without_spending_a_turn(
        self, tmp_path: Path
    ) -> None:
        request = opening(Budget(turns=1))
        async with open_tasks(tmp_path) as owner:
            item = incoming(await reserve(owner, request))
            with pytest.raises(InterruptedError):
                await owner.admit(item, WORKER, lambda: False, wake=False)
        async with open_tasks(tmp_path) as owner:
            replay = await owner.reserve(request, SOURCE, lambda: True)
            admitted = await owner.admit(item, WORKER, lambda: True, wake=True)
            assert replay.receipt.message_id == admitted.id == item.envelope.id

    async def test_stopped_sender_can_retry_an_unpublished_intent_after_restore(
        self, tmp_path: Path
    ) -> None:
        request = opening()
        async with open_tasks(tmp_path) as owner:
            with pytest.raises(BridgeClosed):
                await owner.reserve(request, SOURCE, retiring_sender())
        async with open_tasks(tmp_path) as owner:
            root = await reserve(owner, request)
            parent = await owner.admit(incoming(root), WORKER, lambda: True, wake=True)
            result = reply(parent, "result")
            with pytest.raises(BridgeClosed):
                await owner.reserve(result, WORKER, retiring_sender())
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, result)
            receipt = await owner.confirm(message, result, WORKER, False)
            assert receipt.receipt.message_id == message.id

    async def test_interrupted_publication_blocks_a_competing_step_until_evidence(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            parent = await owner.admit(
                incoming(await reserve(owner, opening())),
                WORKER,
                lambda: True,
                wake=True,
            )
            update = reply(parent, "update")
            message = await reserve(owner, update)
        async with open_tasks(tmp_path) as owner:
            with pytest.raises(SendUnconfirmed) as error:
                await owner.reserve(update, WORKER, lambda: True)
            assert error.value.operation_id == update.operation_id
            assert (
                await owner.reserve(reply(parent, "result"), WORKER, lambda: True)
            ).receipt.code == Reason.CONFLICT
            altered = message.model_copy(update={"payload": "another"})
            assert (
                await owner.admit(incoming(altered), SOURCE, lambda: True, wake=False)
                == Reason.UNKNOWN
            )
            assert (
                await owner.admit(incoming(message), SOURCE, lambda: True, wake=False)
            ).id == message.id
            retry = update.model_copy(update={"id": 2})
            result = await owner.reserve(retry, WORKER, lambda: True)
            assert (
                result.id,
                result.receipt.message_id,
                result.receipt.trace_id,
            ) == (2, message.id, message.trace_id)
            assert (await reserve(owner, reply(parent, "result"))).hops == 2
        assert all(
            b"confidential" not in f.read_bytes() for f in tmp_path.rglob("*.sqlite")
        )

    @pytest.mark.parametrize("disconnect", [False, True])
    async def test_unexposed_last_turn_transfers_and_redelivery_is_free(
        self, tmp_path: Path, disconnect: bool
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            item = incoming(await reserve(owner, opening(Budget(turns=1))))
            other = SpawnContract("other")
            eligible = disconnect_on_withdrawal if disconnect else lambda: False
            withdrawn, winner = await asyncio.gather(
                owner.admit(item, WORKER, eligible, wake=False),
                owner.admit(item, other, lambda: True, wake=True),
                return_exceptions=True,
            )
            assert isinstance(
                withdrawn, asyncio.CancelledError if disconnect else InterruptedError
            )
            assert isinstance(winner, Received)
            assert (
                await owner.admit(item, WORKER, lambda: True, wake=False)
                == Reason.TURNS
            )
        async with open_tasks(tmp_path) as owner:
            retry = await owner.admit(
                incoming(item.envelope, 2), other, lambda: True, wake=True
            )
            assert retry == winner.model_copy(update={"delivery_attempt": 2})

    async def test_missing_journal_reports_why_a_recovered_delivery_was_rejected(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with open_tasks() as owner:
            item = incoming(await reserve(owner, opening()))
        caplog.set_level(logging.INFO, logger="tachles.sidecar.tasks")
        async with open_tasks() as empty:
            assert (
                await empty.admit(item, WORKER, lambda: True, wake=True)
                == Reason.UNKNOWN
            )
            record = caplog.records[-1]
            assert (record.task_id, record.envelope_id, record.outcome) == (
                str(item.envelope.task_id),
                str(item.envelope.id),
                Reason.UNKNOWN,
            )

    async def test_expired_delivery_keeps_its_deadline_notice_after_pruning(
        self, tmp_path: Path
    ) -> None:
        clock = Clock(datetime(2026, 1, 1, tzinfo=UTC))
        root = opening(Budget(timeout=1))
        async with open_tasks(tmp_path, clock=clock.now.timestamp) as owner:
            message = await reserve(owner, root)
            await owner.confirm(message, root, SOURCE, False)
        clock.now += timedelta(seconds=2)
        async with open_tasks(tmp_path, clock=clock.now.timestamp) as restored:
            await assert_expired_delivery(
                restored, incoming(message), WORKER, elapsed=2, limit=1
            )

    async def test_queued_expiry_reports_elapsed_seconds_without_charging_a_turn(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        clock = Clock(datetime(2026, 1, 1, tzinfo=UTC))
        caplog.set_level(logging.INFO, logger="tachles.sidecar.tasks")
        async with open_tasks(clock=lambda: clock.now.timestamp()) as owner:
            request = opening(Budget(timeout=1))
            item = incoming(await reserve(owner, request))
            clock.now += timedelta(seconds=2)
            decision = await owner.admit(item, WORKER, lambda: True, wake=True)
            assert decision == Reason.EXPIRED
            record = caplog.records[-1]
            assert (
                record.msg,
                record.outcome,
                record.used,
                record.limit,
                record.turns,
            ) == ("delivery decision", Reason.EXPIRED, 2, 1, 0)

    @pytest.mark.parametrize(
        ("offset", "allowed"), [(0.99, True), (1, False), (2, False)]
    )
    async def test_deadline_is_absolute_across_restore(
        self, tmp_path: Path, offset: float, allowed: bool
    ) -> None:
        clock = Clock(datetime(2026, 1, 1, tzinfo=UTC))
        request = opening(Budget(timeout=1))
        async with open_tasks(tmp_path, clock=clock.now.timestamp) as owner:
            message = await reserve(owner, request)
            await owner.confirm(message, request, SOURCE, False)
        clock.now += timedelta(seconds=offset)
        async with open_tasks(tmp_path, clock=clock.now.timestamp) as owner:
            retry = await owner.reserve(request, SOURCE, lambda: True)
            decision = await owner.admit(
                incoming(message), WORKER, lambda: True, wake=True
            )
            assert (
                isinstance(decision, Received),
                getattr(retry.receipt, "code", None),
            ) == (allowed, None if allowed else Reason.EXPIRED)

    @given(
        st.lists(
            st.sampled_from(
                ["update", "result", "thanks", "redeliver", "replay", "withdraw"]
            ),
            min_size=1,
            max_size=12,
        )
    )
    @settings(max_examples=30, deadline=None)
    async def test_live_and_restored_steps_follow_the_reference_counter(
        self, commands: list[str]
    ) -> None:
        with TemporaryDirectory() as store:
            live = Path(store) / "live"
            async with checked_owner(live) as owner:
                await play(live, commands, owner)
            await play(Path(store) / "restart", commands)

    @given(
        order=st.permutations(["first", "second", "third"]),
        turns=st.integers(min_value=2, max_value=3),
        grant=st.sampled_from([presets.request_reply(), presets.notification()]),
    )
    @settings(max_examples=12, deadline=None)
    async def test_delegated_branches_replay_through_exhaustion_and_expiry(
        self, order: list[str], turns: int, grant: Conversation
    ) -> None:
        clock = EpochClock(1)
        root = opening(Budget(turns=turns))
        manager = SpawnContract(WORKER.name, can_talk_to=order)
        root.delegates[manager.name] = grant
        with TemporaryDirectory() as directory:
            store = Path(directory)
            async with open_tasks(store, clock=clock) as owner:
                item = incoming(await reserve(owner, root))
                parent = await owner.admit(item, manager, lambda: True, wake=True)
                assert parent.grant == grant
                pending = {}
                for name in sorted(order):
                    command = reply(parent, Delegation(delegate_to=name))
                    sent = await owner.reserve(command, manager, lambda: True)
                    pending[name] = incoming(sent.envelope)
                    with pytest.raises(SendUnconfirmed):
                        await owner.reserve(command, manager, lambda: True)
                    await assert_replayed(store, owner, clock=clock)

                branches = {parent.conversation_id}
                children = [
                    SpawnContract(name, can_talk_to=[manager.name]) for name in order
                ]
                for child in children[: turns - 1]:
                    work = await owner.admit(
                        pending[child.name], child, lambda: True, wake=True
                    )
                    assert work.kind == grant.start
                    branches.add(work.conversation_id)
                    await assert_replayed(store, owner, clock=clock)
                assert len(branches) == turns
                last = children[-1]
                refused = await owner.admit(
                    pending[last.name], last, lambda: True, wake=True
                )
                assert refused == Reason.TURNS
                await assert_replayed(store, owner, clock=clock)

                elapsed = root.budget.timeout + 1
                clock.advance(elapsed)
                await owner.prune()
                await assert_expired_delivery(
                    owner, item, manager, elapsed=elapsed, limit=root.budget.timeout
                )
                await assert_replayed(store, owner, clock=clock)

            async with open_tasks(store, clock=clock) as restored:
                retry = await restored.reserve(root, SOURCE, lambda: True)
                assert_refused(retry.receipt, Reason.EXPIRED)
                await assert_expired_delivery(
                    restored, item, manager, elapsed=elapsed, limit=root.budget.timeout
                )
