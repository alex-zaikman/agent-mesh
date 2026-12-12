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

from agentmesh.bridge.errors import BridgeClosed, SendUnconfirmed
from agentmesh.contract.conversation import Budget
from agentmesh.contract.protocol import Reason, Received
from agentmesh.contract.spawn import SpawnContract
from agentmesh.sidecar.tasks import open_tasks
from tests.toolkit.clock import Clock
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    incoming,
    opening,
    play,
    reply,
    reserve,
    retiring_sender,
)


class TestTasks:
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
            item = incoming(await owner.reserve(request, source, lambda: True))
            item.consumer = item.group = worker.queue_group
            parent = await owner.admit(item, worker, lambda: True, wake=True)
            update = await owner.reserve(reply(parent, "update"), worker, lambda: True)
        async with open_tasks(tmp_path) as owner:
            item.attempt = 2
            retry = await owner.admit(item, replacement, lambda: True, wake=True)
            await owner.admit(incoming(update), source, lambda: True, wake=False)
            result = await owner.reserve(
                reply(retry, "result"), replacement, lambda: True
            )
            assert (result.hops, result.in_reply_to, result.conversation_id) == (
                2,
                parent.id,
                parent.conversation_id,
            )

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
            trace = uuid7()
            retry = update.model_copy(update={"id": 2, "correlation_id": trace})
            result = await owner.reserve(retry, WORKER, lambda: True)
            assert (
                result.id,
                result.receipt.message_id,
                result.receipt.correlation_id,
            ) == (2, message.id, trace)
            assert (await reserve(owner, reply(parent, "result"))).hops == 2
        assert all(
            b"confidential" not in f.read_bytes() for f in tmp_path.rglob("*.sqlite")
        )

    async def test_unexposed_last_turn_transfers_and_redelivery_is_free(
        self, tmp_path: Path
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            item = incoming(await reserve(owner, opening(Budget(turns=1))))
            other = SpawnContract("other")
            withdrawn, winner = await asyncio.gather(
                owner.admit(item, WORKER, lambda: False, wake=False),
                owner.admit(item, other, lambda: True, wake=True),
                return_exceptions=True,
            )
            assert isinstance(withdrawn, InterruptedError)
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

    async def test_queued_expiry_reports_elapsed_seconds_without_charging_a_turn(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        clock = Clock(datetime(2026, 1, 1, tzinfo=UTC))
        caplog.set_level(logging.INFO, logger="agentmesh.sidecar.tasks")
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
            st.sampled_from(["update", "result", "thanks", "redeliver", "replay"]),
            min_size=1,
            max_size=12,
        )
    )
    @settings(max_examples=30, deadline=None)
    async def test_restored_steps_follow_the_reference_counter(
        self, commands: list[str]
    ) -> None:
        with TemporaryDirectory() as store:
            await play(Path(store), commands)
