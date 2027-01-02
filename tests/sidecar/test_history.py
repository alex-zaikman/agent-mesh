"""Prove immutable task decisions can be replayed without a writer or an executor."""

from __future__ import annotations

from uuid import uuid7

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import TypeAdapter

from tachles.contract import presets
from tachles.contract.conversation import Budget
from tachles.contract.protocol import Delegation, Reason
from tachles.contract.spawn import SpawnContract
from tachles.sidecar.entries import Admit, Published, Seal, Unsent
from tachles.sidecar.history import Event, advance
from tachles.sidecar.state import operation_key
from tests.toolkit.conversations import SOURCE, WORKER, incoming, opening, reply
from tests.toolkit.history import first_claim, send_entry

EVENT = TypeAdapter(Event)


class TestHistory:
    @given(st.lists(st.sampled_from(["a", "b", "c"]), min_size=1, max_size=10))
    def test_every_prefix_counts_logical_deliveries_even_over_target(
        self, workers: list[str]
    ) -> None:
        root = opening(Budget(turns=1))
        first, message = first_claim(root)
        key = operation_key(message.sender, message.operation_id)
        published = Published(key=key, message=message.id, refused=False)
        events: list[Event] = [first, published]
        task = advance(message.task_id, first.create(message.task_id), published)
        attempts: dict[str, int] = {}
        for worker in workers:
            attempts[worker] = attempts.get(worker, 0) + 1
            item = incoming(message, attempts[worker])
            change = Admit.decide(task, item, task.sends[key], worker, uuid7())
            assert change.refusal(task, task.sends[key]) == (
                Reason.TURNS if len(attempts) > 1 and attempts[worker] == 1 else None
            )
            events.append(change)
            task = advance(task.id, task, change)
            restored = None
            for event in events:
                raw = event.model_dump_json()
                assert root.payload not in raw
                restored = advance(task.id, restored, EVENT.validate_json(raw))
            assert restored == task
            assert task.turn_usage == (len(attempts), 1)
            assert task.retries == sum(attempts.values()) - len(attempts)
            assert {d.worker: d.attempt for d in task.deliveries.values()} == attempts

    def test_retry_keeps_identity_and_does_not_release_a_later_attempt(self) -> None:
        root = opening()
        launch = uuid7()
        first, message = first_claim(root, launch)
        task = advance(message.task_id, None, first)
        key = operation_key(SOURCE.name, root.operation_id)
        retry, second = send_entry(task, root, SOURCE)
        with pytest.raises(ValueError, match="retry"):
            advance(task.id, task, retry)
        failure = Unsent(key=key, message=message.id)
        released = advance(task.id, task, failure)
        different, _ = send_entry(
            released, root.model_copy(update={"payload": "changed"}), SOURCE
        )
        with pytest.raises(ValueError, match="retry"):
            advance(task.id, released, different)
        retried = advance(task.id, released, retry)
        assert task.unsent == set()
        assert retried.deadline == task.deadline
        assert retried.bindings == {WORKER.name: launch}
        assert retried.trace_id == message.trace_id == second.trace_id
        assert retried.sends[key].message_id == second.id != message.id
        with pytest.raises(ValueError, match="non-execution"):
            advance(task.id, retried, failure)
        refused = advance(
            task.id, retried, Published(key=key, message=second.id, refused=True)
        )
        closed = advance(task.id, refused, Seal())
        assert closed.sends[key].storage_refused and closed.sealed
        with pytest.raises(ValueError, match="non-execution"):
            advance(task.id, closed, Unsent(key=key, message=second.id))

    def test_only_the_proven_unsent_delegation_can_use_the_same_parent_and_target(
        self,
    ) -> None:
        root = opening()
        root.delegates[WORKER.name] = presets.request_reply()
        first, message = first_claim(root)
        task = first.create(message.task_id)
        key = operation_key(SOURCE.name, task.id)
        task = advance(
            task.id, task, Published(key=key, message=message.id, refused=False)
        )
        item = incoming(message)
        claim = Admit.decide(task, item, task.sends[key], WORKER.name, uuid7())
        task = advance(task.id, task, claim)
        worker = SpawnContract(WORKER.name, can_talk_to=["reviewer"])
        request = reply(
            task.received(item, worker, claim.delivery),
            Delegation(delegate_to="reviewer"),
        )
        send, child = send_entry(task, request, worker)
        task = advance(task.id, task, send)
        released = advance(
            task.id,
            task,
            Unsent(key=operation_key(worker.name, send.operation), message=child.id),
        )
        assert (
            released.authorize_delegation(
                request.conversation_id, worker.name, message.id, child.target, uuid7()
            )
            == Reason.CONFLICT
        )
        retry, replacement = send_entry(released, request, worker)
        retried = advance(task.id, released, retry)
        assert replacement.id != child.id
        assert replacement.operation_id == child.operation_id
        assert len(retried.sends) == 2
