"""Prove immutable task decisions can be replayed without a writer or an executor."""

from __future__ import annotations

from uuid import uuid7

import pytest
from hypothesis import given
from hypothesis import strategies as st

from tachles.contract import presets
from tachles.contract.conversation import Budget, Kind
from tachles.contract.protocol import Delegation, Reason
from tachles.contract.remote import Assignment
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import agent_subject
from tachles.contract.team import Action, ManagementResult, ManagementStatus
from tachles.sidecar.entries import Admit, Finish, Reserve, Retired, Seal, Unsent
from tachles.sidecar.rights import Consumed, Issued
from tachles.sidecar.state import MutationPhase, MutationRecord, operation_key
from tests.toolkit.conversations import SOURCE, WORKER, incoming, opening, reply
from tests.toolkit.history import CheckedHistory, first_claim, published, send_entry


class TestHistory:
    @given(st.lists(st.sampled_from(["a", "b", "c"]), min_size=1, max_size=10))
    def test_every_prefix_counts_logical_deliveries_even_over_target(
        self, workers: list[str]
    ) -> None:
        root = opening(Budget(turns=1))
        history = CheckedHistory(root)
        first, message = first_claim(root)
        history.append(first)
        fact = published(message)
        task = history.append(fact)
        attempts: dict[str, int] = {}
        for worker in workers:
            attempts[worker] = attempts.get(worker, 0) + 1
            item = incoming(message, attempts[worker])
            step = task.sends[fact.key]
            change = Admit.decide(task, item, step, worker, uuid7())
            assert change.refusal(task, step) == (
                Reason.TURNS if len(attempts) > 1 and attempts[worker] == 1 else None
            )
            task = history.append(change)
            assert task.turn_usage == (len(attempts), 1)
            assert task.retries == sum(attempts.values()) - len(attempts)
            assert {d.worker: d.attempt for d in task.deliveries.values()} == attempts

    def test_retry_keeps_identity_and_does_not_release_a_later_attempt(self) -> None:
        root = opening()
        history = CheckedHistory(root)
        launch = uuid7()
        first, message = first_claim(root, launch)
        task = history.append(first)
        key = operation_key(SOURCE.name, root.operation_id)
        retry, second = send_entry(task, root, SOURCE)
        with pytest.raises(ValueError, match="retry"):
            history.append(retry)
        failure = Unsent(key=key, message=message.id)
        released = history.append(failure)
        different, _ = send_entry(
            released, root.model_copy(update={"payload": "changed"}), SOURCE
        )
        with pytest.raises(ValueError, match="retry"):
            history.append(different)
        with pytest.raises(ValueError, match="publication identity"):
            history.append(published(message))
        retried = history.append(
            retry.model_copy(update={"binding": (WORKER.name, launch)})
        )
        assert task.unsent == set()
        assert released.bindings == {}
        assert retried.deadline == task.deadline
        assert retried.bindings == {WORKER.name: launch}
        assert retried.trace_id == message.trace_id == second.trace_id
        assert retried.sends[key].message_id == second.id != message.id
        with pytest.raises(ValueError, match="non-execution"):
            history.append(failure)
        with pytest.raises(ValueError, match="publication identity"):
            history.append(published(message))
        history.append(published(second, refused=True))
        closed = history.append(Seal())
        assert closed.sends[key].storage_refused and closed.sealed
        with pytest.raises(ValueError, match="non-execution"):
            history.append(Unsent(key=key, message=second.id))

    def test_only_the_proven_unsent_delegation_can_use_the_same_parent_and_target(
        self,
    ) -> None:
        root = opening()
        root.delegates[WORKER.name] = presets.request_reply()
        history = CheckedHistory(root)
        worker = SpawnContract(WORKER.name, can_talk_to=[SOURCE.name, "reviewer"])
        task, parent = history.admit_opening(worker)
        request = reply(parent, Delegation(delegate_to="reviewer"))
        send, child = send_entry(task, request, worker)
        history.append(send)
        released = history.append(
            Unsent(key=operation_key(worker.name, send.operation), message=child.id)
        )
        assert (
            released.authorize_delegation(
                request.conversation_id, worker.name, parent.id, child.target, uuid7()
            )
            == Reason.CONFLICT
        )
        update, progress = send_entry(released, reply(parent, Kind.UPDATE), worker)
        history.append(update)
        current = history.append(published(progress))
        retry, replacement = send_entry(current, request, worker)
        retried = history.append(retry)
        assert replacement.id != child.id
        assert replacement.operation_id == child.operation_id
        assert len(retried.sends) == 3
        key = operation_key(worker.name, request.operation_id)
        assert retried.sends[key].message_id == replacement.id

    def test_released_reply_rechecks_its_parent_after_progress(self) -> None:
        history = CheckedHistory(opening())
        task, parent = history.admit_opening(WORKER)
        request = reply(parent, Kind.RESULT)
        result, message = send_entry(task, request, WORKER)
        update, progress = send_entry(task, reply(parent, Kind.UPDATE), WORKER)
        history.append(result)
        with pytest.raises(ValueError, match="pending branch"):
            history.append(update)
        key = operation_key(WORKER.name, result.operation)
        released = history.append(Unsent(key=key, message=message.id))
        stale, _ = send_entry(released, request, WORKER)
        history.append(update)
        current = history.append(published(progress))
        with pytest.raises(ValueError, match="pending branch"):
            history.append(stale)
        retry, fresh = send_entry(current, request, WORKER)
        history.append(retry)
        progress_key = operation_key(WORKER.name, update.operation)
        with pytest.raises(ValueError, match="non-execution"):
            history.append(Unsent(key=progress_key, message=progress.id))
        settled = history.append(published(fresh))
        assert fresh.hops == progress.hops + 1
        assert settled.receipt(request, WORKER, settled.created).message_id == fresh.id
        assert settled.branches[parent.conversation_id].current == Kind.RESULT

    def test_seal_rejects_new_work_but_preserves_late_evidence(self) -> None:
        history = CheckedHistory(opening())
        task, parent = history.admit_opening(WORKER)
        request = reply(parent, Kind.UPDATE)
        update, progress = send_entry(task, request, WORKER)
        history.append(update)
        history.append(Seal())
        closed = history.append(published(progress))
        assert closed.sealed
        assert closed.receipt(request, WORKER, closed.created).message_id == progress.id
        result, _ = send_entry(closed, reply(parent, Kind.RESULT), WORKER)
        with pytest.raises(ValueError, match="sealed"):
            history.append(result)
        step = closed.sends[operation_key(WORKER.name, update.operation)]
        delivery = Admit.decide(closed, incoming(progress), step, SOURCE.name, uuid7())
        with pytest.raises(ValueError, match="sealed"):
            history.append(delivery)
        assert closed.turn_usage == task.turn_usage

    def test_seal_allows_retirement_but_blocks_creation(self) -> None:
        history = CheckedHistory(opening())
        history.admit_opening(WORKER)
        history.append(Seal())
        actor, operation, target = uuid7(), uuid7(), uuid7()
        key = operation_key(actor, operation)
        creation = MutationRecord(
            actor=actor, intent="create", action=Action.SPAWN, target=None, charged=True
        )
        with pytest.raises(ValueError, match="sealed"):
            history.append(Reserve(key=operation_key(actor, uuid7()), record=creation))
        stop = MutationRecord(
            actor=actor, intent="stop", action=Action.STOP, target=target, charged=False
        )
        history.append(Reserve(key=key, record=stop))
        retired = history.append(Retired(key=key, target=target))
        assert retired.mutations[key].phase == MutationPhase.RETIRED
        outcome = ManagementResult(
            result=ManagementStatus.OK, operation_id=operation, launch_id=target
        )
        settled = history.append(Finish(key=key, outcome=outcome))
        assert settled.sealed
        assert settled.mutations[key].outcome == outcome

    def test_declared_history_consumes_a_right_once(self) -> None:
        root = opening()
        history = CheckedHistory(root)
        launch = uuid7()
        first, message = first_claim(root, launch)
        first = first.model_copy(
            update={"roster": {SOURCE.name: uuid7(), WORKER.name: launch}}
        )
        history.append(first)
        fact = published(message)
        task = history.append(fact)
        item = incoming(message)
        claim = Admit.decide(task, item, task.sends[fact.key], WORKER.name, uuid7())
        admitted = history.append(claim)
        wake = admitted.received(item, WORKER, claim.delivery)
        right = Consumed(
            member=WORKER.name, assignment=Assignment.for_wake(launch, wake)
        )
        consumed = history.append(right)
        assert consumed.consumed == {right.key}
        with pytest.raises(ValueError, match="consumed"):
            history.append(right)
        issued = history.append(Issued(member=WORKER.name, assignment=right.assignment))
        assert issued.issued == {right.key}

    def test_admission_rejects_a_stale_launch_binding(self) -> None:
        root = opening()
        history = CheckedHistory(root)
        launch = uuid7()
        first, message = first_claim(root, launch)
        history.append(first)
        task = history.append(published(message))
        item = incoming(message)
        claim = Admit.decide(
            task, item, task.sends[published(message).key], WORKER.name, uuid7(), launch
        )
        admitted = history.append(claim)
        retry = Admit.decide(
            admitted,
            incoming(message, 2),
            admitted.sends[published(message).key],
            WORKER.name,
            uuid7(),
            uuid7(),
        )
        with pytest.raises(ValueError, match="stale"):
            history.append(retry)

    def test_declared_history_rejects_an_undeclared_peer(self) -> None:
        root = opening()
        history = CheckedHistory(root)
        first, message = first_claim(root)
        first = first.model_copy(
            update={"roster": {SOURCE.name: uuid7(), WORKER.name: uuid7()}}
        )
        history.append(first)
        fact = published(message)
        task = history.append(fact)
        item = incoming(message)
        claim = Admit.decide(task, item, task.sends[fact.key], WORKER.name, uuid7())
        admitted = history.append(claim)
        parent = admitted.received(item, WORKER, claim.delivery)
        send, _ = send_entry(admitted, reply(parent, Kind.UPDATE), WORKER)
        send = send.model_copy(
            update={"step": send.step.model_copy(update={"sender": "outsider"})}
        )
        with pytest.raises(ValueError, match="undeclared"):
            history.append(send)

    def test_finish_rejects_a_spawn_result_for_another_child(self) -> None:
        history = CheckedHistory(opening())
        history.admit_opening(WORKER)
        actor, operation, launch = uuid7(), uuid7(), uuid7()
        key = operation_key(actor, operation)
        history.append(
            Reserve(
                key=key,
                record=MutationRecord(
                    actor=actor,
                    intent="create",
                    action=Action.SPAWN,
                    target=None,
                    charged=True,
                    child="reviewer",
                ),
            )
        )
        with pytest.raises(ValueError, match="launch result"):
            history.append(
                Finish(
                    key=key,
                    outcome=ManagementResult(
                        result=ManagementStatus.OK,
                        operation_id=operation,
                        name="other",
                        subject=agent_subject("other"),
                        launch_id=launch,
                    ),
                )
            )

    def test_finish_binds_a_matching_spawn_child(self) -> None:
        history = CheckedHistory(opening())
        history.admit_opening(WORKER)
        actor, operation, launch = uuid7(), uuid7(), uuid7()
        key = operation_key(actor, operation)
        history.append(
            Reserve(
                key=key,
                record=MutationRecord(
                    actor=actor,
                    intent="create",
                    action=Action.SPAWN,
                    target=None,
                    charged=True,
                    child="reviewer",
                ),
            )
        )
        finished = history.append(
            Finish(
                key=key,
                outcome=ManagementResult(
                    result=ManagementStatus.OK,
                    operation_id=operation,
                    name="reviewer",
                    subject=agent_subject("reviewer"),
                    launch_id=launch,
                ),
            )
        )
        assert finished.bindings["reviewer"] == launch

    def test_declared_unsent_opening_keeps_roster_bindings(self) -> None:
        root = opening()
        history = CheckedHistory(root)
        roster = {SOURCE.name: uuid7(), WORKER.name: uuid7()}
        first, message = first_claim(root, roster[WORKER.name])
        first = first.model_copy(update={"roster": roster})
        opened = history.append(first)
        released = history.append(
            Unsent(key=published(message).key, message=message.id)
        )
        assert opened.bindings == roster
        assert released.bindings == roster

    def test_declared_history_rejects_an_opening_outside_the_roster(self) -> None:
        root = opening()
        history = CheckedHistory(root)
        first, _message = first_claim(root)
        first = first.model_copy(update={"roster": {WORKER.name: uuid7()}})
        with pytest.raises(ValueError, match="roster"):
            history.append(first)

    def test_declared_history_rejects_creation(self) -> None:
        root = opening()
        history = CheckedHistory(root)
        first, message = first_claim(root)
        first = first.model_copy(
            update={"roster": {SOURCE.name: uuid7(), WORKER.name: uuid7()}}
        )
        history.append(first)
        history.append(published(message))
        with pytest.raises(ValueError, match="roster"):
            history.append(
                Reserve(
                    key=operation_key(uuid7(), uuid7()),
                    record=MutationRecord(
                        actor=uuid7(),
                        intent="create",
                        action=Action.SPAWN,
                        target=None,
                        charged=True,
                    ),
                )
            )
