"""A Python text agent receives messages, and the mesh reports each delivery."""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING

import pytest
from opentelemetry import trace

from agentmesh.spawner import (
    Kind,
    Received,
    SpawnContract,
    on_text,
    open_mesh,
    presets,
)
from tests.toolkit.servers import pinned

if TYPE_CHECKING:
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]
TASK_LOGGER = "agentmesh.sidecar.tasks"


async def test_text_agent_gets_the_text_and_the_observer_sees_the_delivery() -> None:
    seen: list[tuple[str, str, str, str]] = []
    texts: asyncio.Queue[str] = asyncio.Queue()

    def observe(recipient: str, message: Received) -> None:
        seen.append((message.sender, recipient, message.kind, message.payload))

    async def take(text: str) -> None:
        texts.put_nowait(text)

    async with open_mesh(pinned(), on_message=observe) as mesh:
        source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(take))
        await mesh.spawn(SpawnContract("sink"), on_text(take))
        await mesh.start_task(
            source, "sink", "hello sink", conversation=presets.notification()
        )

        assert (await texts.get(), seen) == (
            "hello sink",
            [("source", "sink", Kind.NOTICE, "hello sink")],
        )


async def test_a_failing_observer_is_logged_and_delivery_continues(
    caplog: pytest.LogCaptureFixture,
    recording: Capture,
) -> None:
    received: list[str] = []
    observed: list[trace.SpanContext] = []

    def observe(_recipient: str, message: Received) -> None:
        observed.append(trace.get_current_span().get_span_context())
        raise RuntimeError(f"observer failed on {message.payload}")

    async def take(text: str) -> None:
        received.append(text)

    with caplog.at_level(logging.WARNING, logger=TASK_LOGGER):
        async with open_mesh(pinned(), on_message=observe) as mesh:
            source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(take))
            await mesh.spawn(SpawnContract("sink"), on_text(take))
            receipt = await mesh.start_task(
                source, "sink", "still here", conversation=presets.notification()
            )
            (delivery,) = await recording.ended("process agent.sink", receipt.trace_id)

    assert received == ["still here"]
    assert observed == [delivery.context]
    assert delivery.status.status_code != trace.StatusCode.ERROR
    recording.assert_absent(received[0])
    warnings = [
        r.getMessage()
        for r in caplog.records
        if r.name == TASK_LOGGER and r.levelno >= logging.WARNING
    ]
    assert warnings == ["message observer failed"]
