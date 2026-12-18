"""Check the binding between authenticated publications and transient parents."""

from __future__ import annotations

import gc
import sys
import weakref
from typing import TYPE_CHECKING

import pytest

from agentmesh.bus.streams import header_size, publication_headers
from agentmesh.contract.protocol import Reason, Received
from agentmesh.sidecar.processing import DeliveryScope, delivery_parent
from agentmesh.sidecar.publication import PublicationScope
from agentmesh.sidecar.state import LinkGeneration, Reserved
from agentmesh.sidecar.tasks import open_tasks
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    incoming,
    opening,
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
