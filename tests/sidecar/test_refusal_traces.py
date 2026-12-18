"""Keep refusal events scoped to the authority of their caller."""

from __future__ import annotations

import asyncio
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from opentelemetry.trace import StatusCode

from agentmesh.contract.conversation import Kind
from agentmesh.contract.protocol import Reason, Received, Sent
from agentmesh.sidecar.management import Authority
from agentmesh.sidecar.tasks import open_tasks
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names
from tests.toolkit.clock import LoopClock
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    assert_refused,
    incoming,
    opening,
    reply,
    reserve,
)
from tests.toolkit.journal import reserve_during_commit

if TYPE_CHECKING:
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]


async def test_refusal_logs_the_receipt_trace(recording: Capture) -> None:
    async with open_tasks() as owner:
        with ot.trace_scope():
            task = opening()
            item = incoming(await reserve(owner, task))
        parent = await owner.admit(item, WORKER, lambda: True, wake=True)
        assert isinstance(parent, Received)
        result = await owner.reserve(reply(parent, Kind.ACCEPT), WORKER, lambda: True)
        assert isinstance(result, Sent)
        receipt = result.receipt
        assert_refused(receipt, Reason.KIND)
        assert receipt.trace_id == task.trace_id
        (span,) = recording.matching(f"{names.SEND} {SOURCE.subject}", task.trace_id)
        log = recording.decision(receipt.operation_id)
        assert span.context is not None
        assert (log.trace_id, log.span_id) == (task.trace_id.int, span.context.span_id)


async def test_expiry_during_save_records_one_failed_send(
    recording: Capture, tmp_path: Path
) -> None:
    clock = LoopClock(lambda: 1.0)
    async with open_tasks(tmp_path, clock=clock) as owner:
        with ot.trace_scope():
            task = opening()
            item = incoming(await reserve(owner, task))
        parent = await owner.admit(item, WORKER, lambda: True, wake=True)
        assert isinstance(parent, Received)
        request = reply(parent, Kind.RESULT)
        result = await reserve_during_commit(
            owner, request, partial(clock.advance, task.budget.timeout)
        )
        assert isinstance(result, Sent)
        assert_refused(result.receipt, Reason.EXPIRED)
        (span,) = recording.matching(f"{names.SEND} {SOURCE.subject}")
        assert span.context is not None
        assert span.context.trace_id == result.receipt.trace_id.int == task.trace_id.int
        assert span.status.status_code == StatusCode.ERROR
        assert span.attributes[names.ERROR] == Reason.EXPIRED
        (refusal,) = recording.points(names.REFUSALS)
        assert refusal.value == 1
        assert refusal.attributes and refusal.attributes[names.ERROR] == Reason.EXPIRED


async def test_lost_authority_during_save_detaches_refusal(
    recording: Capture, tmp_path: Path
) -> None:
    async with open_tasks(tmp_path) as owner:
        with ot.trace_scope() as identity:
            task = opening()
            item = incoming(await reserve(owner, task))
        parent = await owner.admit(item, WORKER, lambda: True, wake=True)
        assert isinstance(parent, Received)
        connected = asyncio.Event()
        connected.set()
        owner.authorities[WORKER.name] = Authority(
            frozenset(),
            lambda *_: pytest.fail("unexpected management request"),
            ready=True,
            connected=connected.is_set,
        )
        request = reply(parent, Kind.RESULT)
        result = await reserve_during_commit(owner, request, connected.clear)
        assert isinstance(result, Sent)
        assert_refused(result.receipt, Reason.PERMISSION)
        assert result.receipt.trace_id != identity
        (span,) = recording.matching(f"{names.SEND} {SOURCE.subject}")
        assert span.status.status_code == StatusCode.ERROR
        (refusal,) = recording.matching(names.REFUSAL, result.receipt.trace_id)
        log = recording.decision(result.receipt.operation_id)
        assert refusal.context is not None
        assert (log.trace_id, log.span_id) == (
            result.receipt.trace_id.int,
            refusal.context.span_id,
        )
    # A refused write must not consume the worker's right to reply.
    async with open_tasks(tmp_path) as restarted:
        retried = await reserve(restarted, request)
        assert retried.in_reply_to == parent.id
        assert retried.trace_id == identity
