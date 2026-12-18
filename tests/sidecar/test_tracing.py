"""Check the binding between authenticated publications and transient parents."""

from __future__ import annotations

import asyncio
import gc
import sys
import weakref
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from opentelemetry.trace import StatusCode

from agentmesh.bus.streams import header_size, publication_headers
from agentmesh.contract.conversation import Kind
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES
from agentmesh.contract.protocol import Reason, Received, Sent
from agentmesh.sidecar.management import Authority
from agentmesh.sidecar.state import LinkGeneration, Reserved
from agentmesh.sidecar.tasks import open_tasks
from agentmesh.sidecar.tracing import DeliveryScope, PublicationScope, delivery_parent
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


@pytest.mark.parametrize("roots", [(), ("agent",)])
@pytest.mark.parametrize("offset", [0, -1])
async def test_header_threshold_and_binding(
    recording: Capture, roots: tuple[str, ...], offset: int
) -> None:
    async with open_tasks() as owner:
        with (
            ot.operation(names.TASK_START) as start,
            PublicationScope(LinkGeneration(), roots, 0) as scope,
        ):
            task = opening()
            producer = start.get_span_context()
            result = await owner.reserve(task, SOURCE, lambda: True)
            assert isinstance(result, Reserved)
            headers = (
                publication_headers(str(result.envelope.id), None) if roots else {}
            )
            scope.limit = (
                len(result.payload) + header_size(headers | ot.inject()) + offset
            )
            scope.begin(owner._tasks[result.envelope.task_id], task, result)
            assert bool(scope.headers) == (offset == 0)
            sent = ot.current()
        item = incoming(result.envelope)
        item.headers = scope.headers.copy()
        bad = incoming(result.envelope.model_copy(update={"payload": "changed"}))
        assert await owner.admit(bad, WORKER, lambda: True, wake=True) == Reason.UNKNOWN
        assert isinstance(
            await owner.admit(item, WORKER, lambda: True, wake=True), Received
        )
        assert delivery_parent(item).span_id == (
            sent.span_id if offset == 0 else producer.span_id
        )
        for fields in (
            {},
            {"traceparent": f"00-{task.trace_id.hex}-{producer.span_id:016x}-01"},
            {"traceparent": f"00-{task.trace_id.hex}-{sent.span_id:016x}-00"},
            scope.headers | {"tracestate": "other=value"},
        ):
            item.headers = fields
            assert delivery_parent(item).span_id == producer.span_id


@pytest.mark.parametrize("sdk", [False, True])
async def test_retained_admissions_and_expiry(
    request: pytest.FixtureRequest, sdk: bool
) -> None:
    if sdk:
        request.getfixturevalue("recording")
    now = 1.0
    generation = LinkGeneration()
    with ot.trace_scope():
        async with open_tasks(clock=lambda: now) as owner:
            parents = set()
            refs = []
            for _ in range(2):
                with (
                    ot.operation(names.TASK_START),
                    PublicationScope(generation, (), 10000) as scope,
                ):
                    task = opening()
                    result = await owner.reserve(
                        task, SOURCE, lambda: True, publication=scope
                    )
                    assert isinstance(result, Reserved)
                    assert bool(scope.headers) == sdk
                item = incoming(result.envelope)
                item.headers = scope.headers
                await owner.admit(item, WORKER, lambda: True, wake=True)
                with DeliveryScope(generation) as delivery:
                    delivery.begin(item)
                    delivery.attach()
                    delivery.success = True
                retained = owner._tasks[task.operation_id]
                parents.add(retained.opening.span_id)
                (admission,) = retained.deliveries.values()
                refs.append(weakref.ref(admission))
                assert admission is item._admission
                value = admission._delivery_parent
                assert (value is not None) == sdk
                if value:
                    print(
                        "bytes for delivery and parent slots",
                        sys.getsizeof(value) + sys.getsizeof(value.parent),
                    )
                    assert str(value.parent.span_id) not in retained.model_dump_json()
                assert (
                    type(retained)
                    .model_validate_json(retained.model_dump_json())
                    .deliveries.copy()
                    .popitem()[1]
                    ._delivery_parent
                    is None
                )
                assert len(retained.sends) == len(retained.deliveries) == 1
                del item, retained, delivery, admission
            assert len(parents) == len(owner._tasks) == 2
            now = 1e9
            await owner.prune()
            assert not owner._tasks
            gc.collect()
            assert all(ref() is None for ref in refs)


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
