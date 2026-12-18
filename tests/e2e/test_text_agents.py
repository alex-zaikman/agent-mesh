"""A Python text agent receives messages, and the mesh reports each delivery."""

from __future__ import annotations

import asyncio
import logging

import pytest

from agentmesh.spawner import (
    Kind,
    Received,
    SpawnContract,
    on_text,
    open_mesh,
    presets,
)
from tests.toolkit.servers import pinned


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
) -> None:
    texts: asyncio.Queue[str] = asyncio.Queue()

    def observe(_recipient: str, _message: Received) -> None:
        raise RuntimeError("observer bug")

    async def take(text: str) -> None:
        texts.put_nowait(text)

    with caplog.at_level(logging.WARNING, logger="agentmesh.sidecar.tasks"):
        async with open_mesh(pinned(), on_message=observe) as mesh:
            source = await mesh.spawn(SpawnContract("source", ["sink"]), on_text(take))
            await mesh.spawn(SpawnContract("sink"), on_text(take))
            await mesh.start_task(
                source, "sink", "still here", conversation=presets.notification()
            )
            received = await texts.get()

    assert (received, [r.getMessage() for r in caplog.records]) == (
        "still here",
        ["message observer failed"],
    )
