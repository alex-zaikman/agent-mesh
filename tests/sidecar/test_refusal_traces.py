"""Keep refusal events scoped to the authority of their caller."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from opentelemetry.trace import StatusCode

from agentmesh.contract.conversation import Kind
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES
from agentmesh.contract.protocol import Reason, Received, Sent
from agentmesh.sidecar.management import Authority
from agentmesh.sidecar.publication import PublicationScope
from agentmesh.sidecar.state import LinkGeneration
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
        log = recording.logs.get_finished_logs()[-1].log_record
        assert span.context and log.attributes
        assert log.attributes["operation_id"] == str(receipt.operation_id)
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
        with PublicationScope(LinkGeneration(), (), MAX_ENVELOPE_BYTES) as scope:
            asyncio.get_running_loop().call_soon(clock.advance, task.budget.timeout)
            result = await owner.reserve(
                reply(parent, Kind.RESULT), WORKER, lambda: True, publication=scope
            )
        assert isinstance(result, Sent)
        assert_refused(result.receipt, Reason.EXPIRED)
        (span,) = recording.matching(f"{names.SEND} {SOURCE.subject}")
        assert span.context is not None
        assert span.context.trace_id == result.receipt.trace_id.int == task.trace_id.int
        assert span.status.status_code == StatusCode.ERROR
        assert span.attributes[names.ERROR] == Reason.EXPIRED
        assert not recording.points(names.SENT)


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
        with PublicationScope(LinkGeneration(), (), MAX_ENVELOPE_BYTES) as scope:
            asyncio.get_running_loop().call_soon(connected.clear)
            result = await owner.reserve(
                reply(parent, Kind.RESULT), WORKER, lambda: True, publication=scope
            )
        assert isinstance(result, Sent)
        assert_refused(result.receipt, Reason.PERMISSION)
        assert result.receipt.trace_id != identity
        (span,) = recording.matching(f"{names.SEND} {SOURCE.subject}")
        assert span.status.status_code == StatusCode.ERROR
        (refusal,) = recording.matching(names.REFUSAL, result.receipt.trace_id)
        log = recording.logs.get_finished_logs()[-1].log_record
        assert refusal.context is not None
        assert (log.trace_id, log.span_id) == (
            result.receipt.trace_id.int,
            refusal.context.span_id,
        )
