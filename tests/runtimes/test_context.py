"""A decorated async handler opens with async with and closes on every exit."""

from __future__ import annotations

import asyncio

import pytest
from pydantic import BaseModel, ConfigDict

from agentmesh.runtimes.errors import LifecycleError
from agentmesh.runtimes.handler import in_process
from tests.toolkit.handlers import Hold
from tests.toolkit.processes import HUNG_TEST_GUARD


class Note(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    text: str


def _payload(text: str) -> str:
    return Note(text=text).model_dump_json()


class TestAsyncWith:
    async def test_decorated_handler_runs_inside_the_block(self) -> None:
        received: list[Note] = []

        @in_process(Note)
        async def handle(note: Note) -> None:
            received.append(note)

        async with handle:
            await handle.wake(_payload("hello"))

        assert received == [Note(text="hello")]

    async def test_leaving_the_block_rejects_a_later_wake(self) -> None:
        received: list[Note] = []

        @in_process(Note)
        async def handle(note: Note) -> None:
            received.append(note)

        async with handle:
            await handle.wake(_payload("inside"))

        with pytest.raises(LifecycleError):
            await handle.wake(_payload("outside"))

        assert received == [Note(text="inside")]

    async def test_body_exception_stops_the_runtime(self) -> None:
        @in_process(Note)
        async def handle(_note: Note) -> None:
            return None

        with pytest.raises(RuntimeError, match="boom"):
            async with handle:
                raise RuntimeError("boom")

        with pytest.raises(LifecycleError):
            await handle.wake(_payload("late"))

    async def test_cancellation_during_the_block_stops_the_runtime(self) -> None:
        held = Hold[Note]()

        @in_process(Note)
        async def handle(note: Note) -> None:
            await held(note)

        async def session() -> None:
            async with handle:
                await handle.wake(_payload("held"))

        async with asyncio.timeout(HUNG_TEST_GUARD):
            task = asyncio.create_task(session())
            await held.entered.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert (held.entries, held.cancellations, held.finished.is_set()) == (
            1,
            1,
            True,
        )
        with pytest.raises(LifecycleError):
            await handle.wake(_payload("late"))
        assert held.entries == 1

    async def test_another_task_runs_during_a_turn(self) -> None:
        order: list[str] = []
        entered = asyncio.Event()
        release = asyncio.Event()

        @in_process(Note)
        async def handle(note: Note) -> None:
            order.append(note.text)
            entered.set()
            await release.wait()
            order.append("finished")

        async def other() -> None:
            order.append("other")

        async with asyncio.timeout(HUNG_TEST_GUARD), handle:
            wake = asyncio.create_task(handle.wake(_payload("held")))
            await entered.wait()
            companion = asyncio.create_task(other())
            await companion
            assert not wake.done()
            release.set()
            await wake

        assert order == ["held", "other", "finished"]
