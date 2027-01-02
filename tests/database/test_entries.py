"""Prove journal recovery at real SQLite commit and task handoff boundaries."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager, nullcontext
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid7

import pytest
from opentelemetry.trace import SpanKind, StatusCode

from tachles.bridge.errors import BridgeClosed
from tachles.contract import presets
from tachles.contract.conversation import Budget, Conversation, Kind
from tachles.contract.envelope import MAX_ENVELOPE_BYTES
from tachles.contract.protocol import Delegation, Reason, Received
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import agent_subject
from tachles.database.tasks import Entry, JournalUnavailable, Result, Version, Write
from tachles.database.tasks import Kind as EntryKind
from tachles.sidecar.journal import Batch, replay
from tachles.sidecar.management import Authority
from tachles.sidecar.publication import PublicationScope
from tachles.sidecar.state import Duplicate, LinkGeneration
from tachles.sidecar.tasks import Handoff, open_tasks
from tachles.telemetry import context as ot
from tachles.telemetry import names
from tests.toolkit.clock import EpochClock
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    LaterSave,
    admit_traced_opening,
    assert_refused,
    incoming,
    opening,
    refuse_journal_updates,
    refuse_revision,
    repeat_admission,
    reply,
    reserve,
    retiring_sender,
    seal_task,
)
from tests.toolkit.journal import (
    await_commit,
    cancel_at_commit,
    conflict,
    database,
    disk,
    during_commit,
    lost_ack,
    miss_guards,
    read_task,
    reject_write,
)

if TYPE_CHECKING:
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]


class TestEntries:
    @pytest.mark.parametrize("snapshot", [None, "{}"])
    async def test_legacy_file_is_refused_unchanged(
        self, tmp_path: Path, snapshot: str | None
    ) -> None:
        path = database(tmp_path)
        path.parent.mkdir()
        with disk(tmp_path) as db:
            db.execute("CREATE TABLE tasks(id TEXT PRIMARY KEY, snapshot TEXT)")
            db.execute("INSERT INTO tasks VALUES(?,?)", (str(uuid7()), snapshot))
        before = path.read_bytes()
        with pytest.raises(JournalUnavailable, match="legacy"):
            async with open_tasks(tmp_path):
                pytest.fail("legacy journal accepted")
        assert path.read_bytes() == before

    @pytest.mark.parametrize(
        "damage",
        [
            "DELETE FROM task_entries WHERE revision=1",
            "UPDATE task_entries SET kind='reverse' WHERE revision=2",
            "UPDATE task_entries SET data='{}' WHERE revision=1",
            "UPDATE tasks SET revision=revision+1",
            "UPDATE task_entries SET data=json_set(data,'$.facts[0].message','00000000-0000-0000-0000-000000000000') WHERE revision=2",
            "UPDATE task_entries SET data=json_set(data,'$.change.step.parent','00000000-0000-0000-0000-000000000000') WHERE revision=3",
            "UPDATE task_entries SET data=json_set(data,'$.change.step.branch',NULL) WHERE revision=3",
            "UPDATE task_entries SET data=json_set(data,'$.change.step.hops',0) WHERE revision=3",
        ],
    )
    async def test_broken_history_aborts_restore(
        self, tmp_path: Path, damage: str
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            item = incoming(await reserve(owner, opening()))
            parent = await owner.admit(item, WORKER, lambda: True, wake=True)
            response = reply(parent, Kind.RESULT)
            sent = await reserve(owner, response)
            await owner.confirm(sent, response, WORKER, False)
        with disk(tmp_path) as db:
            db.execute(damage)
        with pytest.raises(JournalUnavailable):
            async with open_tasks(tmp_path):
                pytest.fail("corrupt journal accepted")

    async def test_restore_rejects_distinct_deliveries_over_budget(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, opening(Budget(turns=2)))
            for worker in (WORKER, SpawnContract("second")):
                received = await owner.admit(
                    incoming(message), worker, lambda: True, wake=True
                )
                assert isinstance(received, Received)
        with disk(tmp_path) as db:
            changed = db.execute(
                "UPDATE task_entries SET data=json_set(data,'$.change.start.budget.turns',1) WHERE kind=?",
                (EntryKind.OPEN,),
            )
            assert changed.rowcount == 1
        with pytest.raises(JournalUnavailable):
            async with open_tasks(tmp_path):
                pytest.fail("restored an over-budget journal")

    async def test_opening_cannot_start_with_a_spent_hop(self, tmp_path: Path) -> None:
        async with open_tasks(tmp_path) as owner:
            await reserve(owner, opening())
        with disk(tmp_path) as db:
            changed = db.execute(
                "UPDATE task_entries SET data=json_set(data,'$.change.step.hops',1)"
            )
            assert changed.rowcount == 1
        with pytest.raises(JournalUnavailable):
            async with open_tasks(tmp_path):
                pytest.fail("restored a nonzero opening depth")

    async def test_restore_rejects_a_reply_forbidden_by_the_conversation(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            item = incoming(await reserve(owner, opening()))
            parent = await owner.admit(item, WORKER, lambda: True, wake=True)
            denied = await owner.reserve(
                reply(parent, Kind.ANSWER), WORKER, lambda: True
            )
            assert_refused(denied.receipt, Reason.KIND)
            response = reply(parent, Kind.RESULT)
            sent = await reserve(owner, response)
            await owner.confirm(sent, response, WORKER, False)
            assert owner.approval_window(sent.task_id) == 0
        with disk(tmp_path) as db:
            changed = db.execute(
                "UPDATE task_entries SET data=json_set(data,'$.change.step.kind',?) WHERE kind=?",
                (Kind.ANSWER, EntryKind.SEND),
            )
            assert changed.rowcount == 1
        with pytest.raises(JournalUnavailable):
            async with open_tasks(tmp_path):
                pytest.fail("restored a forbidden reply")

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("$.change.step.subject", agent_subject("first")),
            ("$.change.step.hops", 0),
        ],
    )
    async def test_restore_rejects_an_invalid_delegation(
        self, tmp_path: Path, field: str, value: str | int
    ) -> None:
        manager = SpawnContract(WORKER.name, can_talk_to=["first", "second"])
        root = opening()
        root.delegates[manager.name] = presets.request_reply()
        async with open_tasks(tmp_path) as owner:
            item = incoming(await reserve(owner, root))
            parent = await owner.admit(item, manager, lambda: True, wake=True)
            first = Delegation(delegate_to="first")
            await owner.reserve(reply(parent, first), manager, lambda: True)
            denied = await owner.reserve(reply(parent, first), manager, lambda: True)
            assert_refused(denied.receipt, Reason.CONFLICT)
            second = reply(parent, Delegation(delegate_to="second"))
            other = await owner.reserve(second, manager, lambda: True)
            assert (
                read_task(owner, root.operation_id).sends
                == owner._tasks[root.operation_id].sends
            )
        with disk(tmp_path) as db:
            changed = db.execute(
                "UPDATE task_entries SET data=json_set(data,?,?) "
                "WHERE kind=? AND json_extract(data,'$.change.step.subject')=?",
                (field, value, EntryKind.SEND, other.envelope.target),
            )
            assert changed.rowcount == 1
        with pytest.raises(JournalUnavailable):
            async with open_tasks(tmp_path):
                pytest.fail("restored an invalid delegation")

    async def test_restore_rejects_pooled_delivery_to_the_requester(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            item = incoming(await reserve(owner, opening()))
            item.group = item.consumer = "pool"
            assert (
                await owner.admit(item, SOURCE, lambda: True, wake=True) == Reason.SELF
            )
            parent = await owner.admit(item, WORKER, lambda: True, wake=True)
            assert isinstance(parent, Received)
        with disk(tmp_path) as db:
            changed = db.execute(
                "UPDATE task_entries SET data=json_set(data,'$.change.delivery.worker',?) WHERE kind=?",
                (SOURCE.name, EntryKind.ADMIT),
            )
            assert changed.rowcount == 1
        with pytest.raises(JournalUnavailable):
            async with open_tasks(tmp_path):
                pytest.fail("restored a pooled self-delivery")

    @pytest.mark.parametrize("target", ["INSERT ON tasks", "INSERT ON task_entries"])
    async def test_opening_is_atomic(self, tmp_path: Path, target: str) -> None:
        request = opening()
        async with open_tasks(tmp_path) as owner:
            with reject_write(tmp_path, target), pytest.raises(JournalUnavailable):
                await reserve(owner, request)
            with disk(tmp_path) as db:
                assert db.execute("SELECT count(*) FROM tasks").fetchone() == (0,)
            message = await reserve(owner, request)
            assert message.task_id == request.operation_id

    @pytest.mark.parametrize(
        ("offline", "expected"), [(False, BridgeClosed), (True, JournalUnavailable)]
    )
    async def test_lost_withdrawal_cannot_block_a_fresh_deadline(
        self, tmp_path: Path, offline: bool, expected: type[Exception]
    ) -> None:
        clock = EpochClock(1)
        request = opening(Budget(timeout=1))
        async with open_tasks(tmp_path, clock=clock) as owner:
            with lost_ack(owner, number=2, offline=offline), pytest.raises(expected):
                await owner.reserve(request, SOURCE, retiring_sender())
            clock.advance(2)
            await owner.prune()
            message = await reserve(owner, request)
            assert owner.remaining(message.task_id) == 1
            assert read_task(owner, message.task_id).created == clock.now

    async def test_unresolved_opening_and_failed_delete_are_recovered_before_reopening(
        self, tmp_path: Path
    ) -> None:
        request = opening()
        async with open_tasks(tmp_path) as owner:
            with lost_ack(owner, offline=True), pytest.raises(JournalUnavailable):
                await reserve(owner, request)
            assert owner.remaining(request.operation_id) == 0
            stale = read_task(owner, request.operation_id)
            head = owner._journal.read(replay, stale.id)[0].head
            with (
                reject_write(tmp_path, "DELETE ON tasks"),
                pytest.raises(JournalUnavailable),
            ):
                await owner.prune()
            assert owner.remaining(stale.id) == 0
            await owner.prune()
            message = await reserve(owner, request)
            token = Version(1, uuid7())
            for next_head in (
                None,
                replace(head, version=token),
                replace(head, version=token, expired=True),
            ):
                assert (
                    owner._journal.write(Write(stale.id, head.version, next_head, {}))
                    == Result.CONFLICT
                )
            assert (
                read_task(owner, stale.id).sends == owner._tasks[message.task_id].sends
            )

    async def test_proven_commit_dispatches_once_despite_lost_ack(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, opening(Budget(turns=1)))
            calls = []
            handoff = Handoff(None, lambda item: calls.append(item) is None)
            with lost_ack(owner):
                received = await owner.admit(
                    incoming(message), WORKER, lambda: True, wake=True, handoff=handoff
                )
            assert calls == [received]
            assert read_task(owner, message.task_id).turn_usage == (1, 1)

    async def test_absent_commit_dispatches_only_on_retry(self, tmp_path: Path) -> None:
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, opening(Budget(turns=1)))
            calls = []
            handoff = Handoff(None, lambda item: calls.append(item) is None)
            with lost_ack(owner, commit=False), pytest.raises(JournalUnavailable):
                await owner.admit(
                    incoming(message), WORKER, lambda: True, wake=True, handoff=handoff
                )
            assert not calls
            received = await owner.admit(
                incoming(message), WORKER, lambda: True, wake=True, handoff=handoff
            )
            assert calls == [received]
            assert read_task(owner, message.task_id).turn_usage == (1, 1)

    @pytest.mark.parametrize(
        ("attempt", "error"),
        [
            (await_commit, JournalUnavailable),
            (cancel_at_commit, asyncio.CancelledError),
        ],
    )
    async def test_abandoned_commit_refunds_after_storage_recovers(
        self,
        tmp_path: Path,
        attempt: Callable[..., Awaitable[None]],
        error: type[BaseException],
    ) -> None:
        request = opening(Budget(turns=1))
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, request)
            work = owner.admit(
                incoming(msg),
                WORKER,
                lambda: True,
                wake=True,
                handoff=Handoff(None, lambda _: pytest.fail("abandoned handoff")),
            )
            with pytest.raises(error):
                await attempt(owner, work, fault=lost_ack(owner, offline=True))
            with refuse_journal_updates(tmp_path), pytest.raises(JournalUnavailable):
                await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            assert owner._tasks[msg.task_id].turn_usage == (0, 1)
            result = await owner.admit(
                incoming(msg), SpawnContract("other"), lambda: True, wake=True
            )
            replay = await owner.reserve(request, SOURCE, lambda: True)
            assert result.id == msg.id == replay.receipt.message_id
            assert read_task(owner, msg.task_id).turn_usage == (1, 1)

    @pytest.mark.parametrize("offline", [True, False])
    async def test_cancelled_turn_refusal_counts_the_committed_write_once(
        self, tmp_path: Path, offline: bool
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, opening(Budget(turns=1)))
            await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            with pytest.raises(asyncio.CancelledError):
                await cancel_at_commit(
                    owner,
                    owner.admit(
                        incoming(msg),
                        SpawnContract("other"),
                        lambda: True,
                        wake=True,
                        report=lambda _: pytest.fail("notice on cancellation"),
                    ),
                    fault=lost_ack(owner, offline=offline),
                )
            await owner.prune()
            await owner.prune()
            task = read_task(owner, msg.task_id)
            assert (task.turn_usage, task.refusals) == ((1, 1), {Reason.TURNS: 1})
            assert owner._tasks[msg.task_id].refusals == task.refusals

    async def test_cancelled_committed_send_refusal_keeps_replay_read_only(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            request = opening()
            message = await reserve(owner, request)
            parent = await owner.admit(
                incoming(message), WORKER, lambda: True, wake=True
            )
            original = await owner.reserve(request, SOURCE, lambda: True)
            with pytest.raises(asyncio.CancelledError):
                await cancel_at_commit(owner, refuse_revision(owner, message, parent))
            assert read_task(owner, message.task_id).refusals == {Reason.KIND: 1}
            with refuse_journal_updates(tmp_path):
                assert await owner.reserve(request, SOURCE, lambda: True) == original

    async def test_absent_admission_has_no_refusal_charge(self, tmp_path: Path) -> None:
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, opening(Budget(turns=1)))
            await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            with pytest.raises(asyncio.CancelledError):
                await cancel_at_commit(
                    owner,
                    owner.admit(
                        incoming(msg), SpawnContract("other"), lambda: True, wake=True
                    ),
                    fault=lost_ack(owner, commit=False),
                )
            assert not read_task(owner, msg.task_id).refusals

    @pytest.mark.parametrize(
        ("eligible", "outcome", "retries"),
        [(True, nullcontext(), 1), (False, pytest.RaisesGroup(InterruptedError), 0)],
    )
    async def test_wake_and_abandonment_during_save_survive_view_change(
        self,
        tmp_path: Path,
        eligible: bool,
        outcome: AbstractContextManager[object],
        retries: int,
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, opening())
            parent = await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            with outcome:
                async with during_commit(
                    owner,
                    owner.admit(incoming(msg, 2), WORKER, lambda: eligible, wake=True),
                ) as task:
                    owner.observe_wake(WORKER.name, parent)
                    owner.abandon(parent)
                assert task.result().delivery_attempt == 2
            assert owner.abandoned(msg.task_id, msg.id)
        async with open_tasks(tmp_path) as restored:
            task = restored._tasks[msg.task_id]
            assert (task.wakes, task.retries) == (1, retries)
            assert not restored.abandoned(msg.task_id, msg.id)

    @pytest.mark.parametrize(
        ("save", "expected"),
        [
            (refuse_revision, Reason.KIND),
            (repeat_admission, Duplicate.STALE),
            (seal_task, None),
        ],
    )
    async def test_every_later_save_carries_old_proof(
        self, tmp_path: Path, save: LaterSave, expected: Reason | Duplicate | None
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, opening())
            parent = await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            update = reply(parent, Kind.UPDATE)
            sent = await reserve(owner, update)
            with refuse_journal_updates(tmp_path), pytest.raises(JournalUnavailable):
                await owner.confirm(sent, update, WORKER, False)
            assert await save(owner, msg, parent) == expected
            async with open_tasks(tmp_path) as reader:
                receipt = await reader.reserve(update, WORKER, lambda: True)
                assert receipt.receipt.message_id == sent.id

    async def test_duplicate_save_requires_its_own_write_id(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, opening())
            parent = await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            (before,) = owner._journal.read(replay, msg.task_id)
            with lost_ack(owner, commit=False), pytest.raises(JournalUnavailable):
                await repeat_admission(owner, msg, parent)
            assert owner._journal.read(replay, msg.task_id) == [before]

            with lost_ack(owner):
                assert await repeat_admission(owner, msg, parent) == Duplicate.STALE
            (after,) = owner._journal.read(replay, msg.task_id)
            assert after.task == before.task
            assert after.head.version.revision == before.head.version.revision
            assert after.head.version.write_id != before.head.version.write_id

    async def test_summary_writes_are_bounded_and_clean_replay_is_read_only(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            request = opening()
            message = await reserve(owner, request)
            parent = await owner.admit(
                incoming(message), WORKER, lambda: True, wake=True
            )
            for _ in range(10):
                result = await owner.reserve(
                    reply(parent, Kind.REVISION), WORKER, lambda: True
                )
                assert_refused(result.receipt, Reason.KIND)
            with disk(tmp_path) as db:
                assert db.execute("SELECT total FROM task_refusals").fetchall() == [
                    (10,)
                ]
                assert db.execute("SELECT count(*) FROM task_entries").fetchone() == (
                    2,
                )
                assert request.payload not in str(
                    db.execute("SELECT data FROM task_entries").fetchall()
                )
            with refuse_journal_updates(tmp_path):
                replay = await owner.reserve(request, SOURCE, lambda: True)
                assert replay.receipt.message_id == message.id

    async def test_conflict_reloads_once_then_fails_closed(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            message = await reserve(owner, opening())
            with miss_guards(owner, times=2), pytest.raises(JournalUnavailable):
                await owner.admit(incoming(message), WORKER, lambda: True, wake=True)
            assert not read_task(owner, message.task_id).deliveries
            conflict(tmp_path, message.task_id)
            admitted = await owner.admit(
                incoming(message), WORKER, lambda: True, wake=True
            )
            assert isinstance(admitted, Received)
            assert read_task(owner, message.task_id).turn_usage[0] == 1

    async def test_lost_prune_acknowledgement_summarizes_once(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="tachles.sidecar.tasks")
        clock = EpochClock(1)
        async with open_tasks(tmp_path, clock=clock) as owner:
            request = opening(Budget(timeout=1))
            await reserve(owner, request)
            clock.advance(1)
            with lost_ack(owner, offline=True), pytest.raises(JournalUnavailable):
                await owner.prune()
            await owner.prune()
            await owner.prune()
        async with open_tasks(tmp_path, clock=clock) as owner:
            result = await owner.reserve(request, SOURCE, lambda: True)
            assert_refused(result.receipt, Reason.EXPIRED)
        assert sum(record.msg == "task summary" for record in caplog.records) == 1

    async def test_lost_confirmation_during_read_outage_preserves_all_later_facts(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            root = opening()
            msg = await reserve(owner, root)
            updates = []
            for name in ("first", "second", "third"):
                contract = SpawnContract(name, can_talk_to=[SOURCE.name])
                parent = await owner.admit(
                    incoming(msg), contract, lambda: True, wake=True
                )
                request = reply(parent, Kind.UPDATE)
                result = await owner.reserve(request, contract, lambda: True)
                updates.append((result.envelope, request, contract))
            with lost_ack(owner, offline=True):
                for message, request, contract in updates:
                    with pytest.raises(JournalUnavailable):
                        await owner.confirm(message, request, contract, False)
                with pytest.raises(JournalUnavailable):
                    await owner.seal(msg.task_id)
            assert owner.approval_window(msg.task_id) == 0
            assert (
                await owner.reserve(root, SOURCE, lambda: True)
            ).receipt.message_id == msg.id
            async with open_tasks(tmp_path) as reader:
                assert reader._tasks[msg.task_id].sealed
                for message, request, contract in updates:
                    replayed = await reader.reserve(request, contract, lambda: True)
                    assert replayed.receipt.message_id == message.id

    async def test_failed_handoff_and_reversal_preserve_proof_and_budget(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            root = opening(Budget(turns=1))
            msg = await reserve(owner, root)
            attempts = []
            handoff = Handoff(None, lambda item: bool(attempts.append(item)))
            with (
                reject_write(
                    tmp_path, "INSERT ON task_entries WHEN NEW.kind='reverse'"
                ),
                pytest.raises(JournalUnavailable),
            ):
                await owner.admit(
                    incoming(msg), WORKER, lambda: True, wake=True, handoff=handoff
                )
            assert owner.approval_window(msg.task_id) > 0
            assert len(attempts) == 1
            invalid = await owner.reserve(
                reply(attempts[0], "result"), WORKER, lambda: True
            )
            assert_refused(invalid.receipt, Reason.UNKNOWN)
            replayed = await owner.reserve(root, SOURCE, lambda: True)
            assert replayed.receipt.message_id == msg.id
            assert not read_task(owner, msg.task_id).deliveries
            accepted = await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            assert accepted.conversation_id != attempts[0].conversation_id

    async def test_unavailable_reversal_keeps_sibling_reply_usable(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            root = opening()
            msg = await reserve(owner, root)
            parent = await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            update = reply(parent, Kind.UPDATE)
            with (
                lost_ack(owner, number=2, offline=True),
                pytest.raises(JournalUnavailable),
            ):
                await owner.reserve(update, WORKER, retiring_sender())
            assert not owner.answered(WORKER.name, parent)
            sent = await reserve(owner, reply(parent, Kind.RESULT))
            assert sent.in_reply_to == msg.id
            assert owner.answered(WORKER.name, parent)

    async def test_conflict_reauthorizes_against_replacement_worker(
        self, tmp_path: Path, recording: Capture
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            with ot.operation(names.TASK_START):
                msg = await reserve(owner, opening())
            item = incoming(msg)
            item.group = item.consumer = "pool"
            parent = await owner.admit(item, WORKER, lambda: True, wake=True)
            async with open_tasks(tmp_path) as peer:
                item.attempt += 1
                await peer.admit(item, SpawnContract("other"), lambda: True, wake=True)
            with PublicationScope(LinkGeneration(), (), MAX_ENVELOPE_BYTES) as scope:
                result = await owner.reserve(
                    reply(parent, Kind.RESULT), WORKER, lambda: True, publication=scope
                )
            assert_refused(result.receipt, Reason.UNKNOWN)
            (producer,) = [
                span
                for span in recording.spans.get_finished_spans()
                if span.kind == SpanKind.PRODUCER
            ]
            assert producer.status.status_code == StatusCode.ERROR
            assert result.receipt.trace_id != msg.trace_id
            saved = read_task(owner, msg.task_id)
            assert len(saved.sends) == 1
            assert saved.turn_usage[0] == 1
            assert saved.retries == 1

    async def test_conflict_reuses_one_producer_for_an_unchanged_reply(
        self, tmp_path: Path, recording: Capture
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            identity, _, parent = await admit_traced_opening(owner)
            request = reply(parent, Kind.RESULT)
            conflict(tmp_path, parent.task_id)
            with PublicationScope(LinkGeneration(), (), MAX_ENVELOPE_BYTES) as scope:
                result = await owner.reserve(
                    request, WORKER, lambda: True, publication=scope
                )
            (producer,) = recording.matching(
                names.messaging_span(names.SEND, SOURCE.subject), identity
            )
            assert producer.attributes[names.MESSAGE] == str(result.envelope.id)
            saved = read_task(owner, parent.task_id)
            step = saved.publication(incoming(result.envelope))
            assert scope.digest is not None
            assert step is not None and step.header_digest == scope.digest
            assert len(saved.sends) == 2

    async def test_conflict_refuses_a_changed_but_authorized_reply(
        self, tmp_path: Path, recording: Capture
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            identity, _, parent = await admit_traced_opening(owner)
            request = reply(parent, Kind.RESULT)
            async with open_tasks(tmp_path) as peer:
                update = reply(parent, Kind.UPDATE)
                sent = await reserve(peer, update)
                await peer.confirm(sent, update, WORKER, False)
                before = read_task(peer, parent.task_id)
            with PublicationScope(LinkGeneration(), (), MAX_ENVELOPE_BYTES) as scope:
                result = await owner.reserve(
                    request, WORKER, lambda: True, publication=scope
                )
            assert_refused(result.receipt, Reason.CONFLICT)
            (producer,) = recording.matching(
                names.messaging_span(names.SEND, SOURCE.subject), identity
            )
            assert producer.status.status_code == StatusCode.ERROR
            assert producer.attributes[names.HOPS] == 1
            assert read_task(owner, parent.task_id).sends == before.sends
            assert (await reserve(owner, request)).hops == 2

    async def test_competing_opening_reuses_committed_receipt(
        self, tmp_path: Path
    ) -> None:
        request = opening()
        async with open_tasks(tmp_path) as owner:
            async with open_tasks(tmp_path) as peer:
                message = await reserve(peer, request)
                receipt = await peer.confirm(message, request, SOURCE, False)
            assert await owner.reserve(request, SOURCE, lambda: True) == receipt

    @pytest.mark.parametrize(
        ("grant", "remaining"),
        [(presets.collaboration(), 0), (presets.request_reply(), Budget().timeout)],
    )
    async def test_delegated_result_closes_approval_only_for_equal_rules(
        self, tmp_path: Path, grant: Conversation, remaining: float
    ) -> None:
        clock = EpochClock(1)
        manager = SpawnContract(WORKER.name, can_talk_to=[SOURCE.name, "child"])
        child = SpawnContract("child", can_talk_to=[manager.name])
        root = opening()
        root.delegates[manager.name] = grant
        async with open_tasks(tmp_path, clock=clock) as owner:
            msg = await reserve(owner, root)
            parent = await owner.admit(incoming(msg), manager, lambda: True, wake=True)
            request = reply(parent, Delegation(delegate_to=child.name))
            delegated = await owner.reserve(request, manager, lambda: True)
            work = await owner.admit(
                incoming(delegated.envelope), child, lambda: True, wake=True
            )
            assert owner.approval_window(msg.task_id) == root.budget.timeout
            response = reply(work, Kind.RESULT)
            result = await owner.reserve(response, child, lambda: True)
            await owner.confirm(result.envelope, response, child, False)
            assert owner.approval_window(msg.task_id) == remaining
        async with open_tasks(tmp_path, clock=clock) as restored:
            assert restored.approval_window(msg.task_id) == remaining

    async def test_seal_survives_unresolved_admission(self, tmp_path: Path) -> None:
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, opening())
            with lost_ack(owner, offline=True):
                with pytest.raises(JournalUnavailable):
                    await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
                with pytest.raises(JournalUnavailable):
                    await owner.seal(msg.task_id)
            assert owner.approval_window(msg.task_id) == 0
            await owner.prune()
            task = read_task(owner, msg.task_id)
            assert task.sealed and not task.deliveries
            assert all(step.published for step in task.sends.values())

    async def test_cancel_during_rollback_returns_turn_and_keeps_ingress(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, opening(Budget(turns=1)))
            with pytest.raises(asyncio.CancelledError):
                await cancel_at_commit(
                    owner,
                    owner.admit(incoming(msg), WORKER, lambda: False, wake=True),
                    number=2,
                )
            saved = read_task(owner, msg.task_id)
            assert saved.turn_usage == (0, 1)
            assert all(step.published for step in saved.sends.values())

    async def test_non_tail_reversal_after_summary_does_not_change_the_head(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, opening())
            parent = await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            await owner.reserve(reply(parent, Kind.REVISION), WORKER, lambda: True)
            head = owner._ledger.heads[msg.task_id]
            version = Version(head.version.revision + 1, uuid7())
            reverse = Entry(
                version, EntryKind.REVERSE, Batch(reverse=True).model_dump_json()
            )
            write = Write(
                msg.task_id, head.version, replace(head, version=version), {}, reverse
            )
            assert owner._journal.write(write) == Result.CONFLICT
            assert read_task(owner, msg.task_id).turn_usage[0] == 1

    async def test_route_binding_and_opening_are_all_or_nothing(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            root = opening()
            launch = uuid7()
            owner.remotes[WORKER.name] = (SOURCE.name, "", "", "")
            owner.authorities[WORKER.name] = Authority(
                frozenset(),
                lambda *_: pytest.fail("unexpected management"),
                ready=True,
                launch_id=launch,
                connected=lambda: True,
            )
            with (
                reject_write(tmp_path, "INSERT ON task_entries"),
                pytest.raises(JournalUnavailable),
            ):
                await reserve(owner, root)
            assert not owner.bound(root.operation_id, WORKER.name, launch)
            with lost_ack(owner):
                await reserve(owner, root)
            assert read_task(owner, root.operation_id).bindings == {WORKER.name: launch}

    async def test_later_route_binding_is_hidden_until_commit(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            msg = await reserve(owner, opening())
            parent = await owner.admit(incoming(msg), WORKER, lambda: True, wake=True)
            request = reply(parent, Kind.RESULT)
            launch = uuid7()
            owner.remotes[SOURCE.name] = (WORKER.name, "", "", "")
            owner.authorities[SOURCE.name] = Authority(
                frozenset(),
                lambda *_: pytest.fail("unexpected management"),
                ready=True,
                launch_id=launch,
                connected=lambda: True,
            )
            with (
                reject_write(tmp_path, "INSERT ON task_entries"),
                pytest.raises(JournalUnavailable),
            ):
                await reserve(owner, request)
            assert not read_task(owner, msg.task_id).bindings
            async with during_commit(owner, reserve(owner, request)):
                assert not owner.bound(msg.task_id, SOURCE.name, launch)
                assert not owner.answered(WORKER.name, parent)
            assert owner.bound(msg.task_id, SOURCE.name, launch)
            assert read_task(owner, msg.task_id).bindings == {SOURCE.name: launch}
