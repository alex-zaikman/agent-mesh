"""Check the binding between authenticated publications and transient parents."""

from __future__ import annotations

import asyncio
import gc
import sys
import weakref
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from tachles.bridge.errors import BridgeClosed
from tachles.bus.streams import header_size, publication_headers
from tachles.contract.envelope import MAX_ENVELOPE_BYTES
from tachles.contract.protocol import Reason, Received
from tachles.sidecar.processing import DeliveryScope
from tachles.sidecar.publication import PublicationScope
from tachles.sidecar.state import LinkGeneration, Reserved
from tachles.sidecar.tasks import open_tasks
from tachles.telemetry import context as ot
from tachles.telemetry import names
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    incoming,
    opening,
    reply,
    reserve,
)
from tests.toolkit.journal import conflict, hold_commit, read_task
from tests.toolkit.processes import HUNG_TEST_GUARD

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
            opening_span = start.get_span_context()
            # Size an equivalent envelope before the real reservation fixes its digest.
            async with open_tasks() as probe:
                result = await probe.reserve(task, SOURCE, lambda: True)
                assert isinstance(result, Reserved)
            headers = (
                publication_headers(str(result.envelope.id), None) if roots else {}
            )
            scope.limit = (
                len(result.payload) + header_size(headers | ot.inject()) + offset
            )
            result = await owner.reserve(task, SOURCE, lambda: True, publication=scope)
            assert isinstance(result, Reserved)
            assert bool(scope.headers) == (offset == 0)
            sent = ot.current()
        bad = incoming(result.envelope.model_copy(update={"payload": "changed"}))
        assert await owner.admit(bad, WORKER, lambda: True, wake=True) == Reason.UNKNOWN
        with ot.operation("unrelated") as unrelated:
            forged = unrelated.get_span_context()
        expected = sent if offset == 0 else opening_span
        cases = (
            (scope.headers, expected),
            ({}, opening_span),
            (
                {"traceparent": f"00-{task.trace_id.hex}-{forged.span_id:016x}-01"},
                opening_span,
            ),
            (
                {"traceparent": f"00-{task.trace_id.hex}-{sent.span_id:016x}-00"},
                opening_span,
            ),
            (scope.headers | {"tracestate": "other=value"}, opening_span),
        )
        for attempt, (headers, _) in enumerate(cases, start=1):
            item = incoming(result.envelope, attempt)
            item.headers = headers
            assert isinstance(
                await owner.admit(item, WORKER, lambda: True, wake=True), Received
            )
            with DeliveryScope(LinkGeneration()) as delivery:
                delivery.begin(item)
                delivery.attach()
                delivery.success = True
        spans = recording.matching(recording.PROCESS_WORKER, task.trace_id)
        for span, (_, parent) in zip(spans, cases, strict=True):
            assert span.parent is not None
            assert (span.parent.trace_id, span.parent.span_id) == (
                task.trace_id.int,
                parent.span_id,
            )


async def test_retained_admissions_and_expiry(
    sampling_without_export: bool | None,
) -> None:
    sdk = sampling_without_export is not None
    now = 1.0
    generation = LinkGeneration()
    with ot.trace_scope() as identity:
        async with open_tasks(clock=lambda: now) as owner:
            parents = set()
            refs = []
            for _ in range(2):
                with (
                    ot.operation(names.TASK_START),
                    PublicationScope(generation, (), MAX_ENVELOPE_BYTES) as scope,
                ):
                    task = opening()
                    opening_span = ot.current()
                    result = await owner.reserve(
                        task, SOURCE, lambda: True, publication=scope
                    )
                    assert isinstance(result, Reserved)
                    assert result.envelope.trace_id == identity
                    assert bool(scope.headers) == sdk
                    if sdk:
                        sent = ot.extract(scope.headers)
                        assert sent.trace_id == identity.int
                        assert sent.span_id != opening_span.span_id
                        assert sent.span_id == ot.current().span_id
                        assert sent.trace_flags.sampled is sampling_without_export
                item = incoming(result.envelope)
                item.headers = scope.headers
                await owner.admit(item, WORKER, lambda: True, wake=True)
                retained = owner._tasks[task.operation_id]
                version = owner._ledger.heads[task.operation_id].version
                with DeliveryScope(generation) as delivery:
                    delivery.begin(item)
                    delivery.attach()
                    processed = ot.current()
                    delivery.success = True
                parents.add(retained.opening.span_id)
                (admission,) = retained.deliveries.values()
                refs.append(weakref.ref(admission))
                value = admission._delivery_parent
                assert (value is not None) == sdk
                if value:
                    assert value.generation is generation
                    assert processed.span_id != opening_span.span_id
                    assert value.parent.restore(identity) == processed
                    assert processed.trace_flags.sampled is sampling_without_export
                    print(
                        "bytes for delivery and parent slots",
                        sys.getsizeof(value) + sys.getsizeof(value.parent),
                    )
                assert owner._ledger.heads[task.operation_id].version == version
                (saved,) = read_task(owner, task.operation_id).deliveries.values()
                assert saved._delivery_parent is None
                assert (saved.worker, saved.message_id, saved.attempt) == (
                    WORKER.name,
                    result.envelope.id,
                    item.attempt,
                )
                assert len(retained.sends) == len(retained.deliveries) == 1
                del item, retained, delivery, admission
            assert len(parents) == len(owner._tasks) == 2
            now += task.budget.timeout
            await owner.prune()
            assert not owner._tasks
            gc.collect()
            assert all(ref() is None for ref in refs)


@pytest.mark.parametrize(
    ("change", "outcome"),
    [
        (asyncio.Event.clear, pytest.RaisesGroup(BridgeClosed)),
        (asyncio.Event.set, nullcontext()),
    ],
)
async def test_inflight_attachment_survives_save_and_conflict_until_failed_handoff(
    tmp_path: Path,
    recording: Capture,
    change: Callable[[asyncio.Event], None],
    outcome: AbstractContextManager[object],
) -> None:
    async with open_tasks(tmp_path) as owner:
        generation = LinkGeneration()
        root = opening()
        item = incoming(await reserve(owner, root))
        parent = await owner.admit(item, WORKER, lambda: True, wake=True)
        with DeliveryScope(generation) as scope:
            scope.begin(item)
            response = reply(parent, "update")
            enabled = asyncio.Event()
            enabled.set()
            with outcome:
                async with (
                    asyncio.timeout(HUNG_TEST_GUARD),
                    asyncio.TaskGroup() as group,
                    hold_commit(owner) as writing,
                ):
                    pending = group.create_task(
                        owner.reserve(response, WORKER, enabled.is_set)
                    )
                    await writing.wait()
                    scope.attach()
                    owner.abandon(parent)
                    change(enabled)
                pending.result()
            conflict(tmp_path, root.operation_id)
            await owner.admit(incoming(item.envelope), WORKER, lambda: True, wake=True)
            (delivery,) = owner._tasks[root.operation_id].deliveries.values()
            assert scope.value is not None and delivery._delivery_parent is scope.value
            assert owner.abandoned(root.operation_id, parent.id)
        assert delivery._delivery_parent is None
