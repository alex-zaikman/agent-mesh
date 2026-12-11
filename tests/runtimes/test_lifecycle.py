"""A runtime admits one turn at a time and shuts down once."""

from __future__ import annotations

import asyncio

import pytest
from pydantic import BaseModel, ConfigDict

from agentmesh.runtimes.errors import LifecycleError
from agentmesh.runtimes.handler import InProcessRuntime
from tests.toolkit.handlers import Hold


class Note(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    text: str


def _payload(text: str) -> str:
    return Note(text=text).model_dump_json()


class TestRuntimeLifecycle:
    async def test_wake_before_start_does_not_run(self) -> None:
        held = Hold[Note]()
        runtime = InProcessRuntime(Note, held)

        with pytest.raises(LifecycleError):
            await runtime.wake(_payload("early"))

        assert held.entries == 0

    async def test_second_start_is_rejected(self) -> None:
        runtime = InProcessRuntime(Note, Hold[Note]())
        await runtime.start()

        with pytest.raises(LifecycleError):
            await runtime.start()

    async def test_wake_during_a_turn_does_not_enter(self) -> None:
        held = Hold[Note]()
        runtime = InProcessRuntime(Note, held)
        await runtime.start()
        first = asyncio.create_task(runtime.wake(_payload("first")))
        await held.entered.wait()

        with pytest.raises(LifecycleError):
            await runtime.wake(_payload("second"))

        assert held.entries == 1
        held.release.set()
        await first
        assert held.entries == 1

    async def test_wake_after_stop_is_rejected(self) -> None:
        held = Hold[Note]()
        runtime = InProcessRuntime(Note, held)
        await runtime.start()
        await runtime.stop()

        with pytest.raises(LifecycleError):
            await runtime.wake(_payload("late"))

        assert held.entries == 0

    async def test_cancelled_turn_can_run_again(self) -> None:
        held = Hold[Note]()
        runtime = InProcessRuntime(Note, held)
        await runtime.start()
        wake = asyncio.create_task(runtime.wake(_payload("held")))
        await held.entered.wait()
        wake.cancel()
        with pytest.raises(asyncio.CancelledError):
            await wake

        assert (held.entries, held.cancellations, held.finished.is_set()) == (
            1,
            1,
            True,
        )
        held.release.set()
        await runtime.wake(_payload("next"))
        assert held.entries == 2

    async def test_stop_cancels_the_active_turn(self) -> None:
        held = Hold[Note]()
        runtime = InProcessRuntime(Note, held)
        await runtime.start()
        wake = asyncio.create_task(runtime.wake(_payload("held")))
        await held.entered.wait()

        await runtime.stop()
        outcome = await asyncio.gather(wake, return_exceptions=True)

        assert len(outcome) == 1
        assert isinstance(outcome[0], LifecycleError)
        assert str(outcome[0]) == "runtime stopped during the turn"
        assert (held.entries, held.cancellations, held.finished.is_set()) == (
            1,
            1,
            True,
        )
        with pytest.raises(LifecycleError):
            await runtime.wake(_payload("late"))
        assert held.entries == 1

    async def test_cancelled_stop_waiter_sees_cleanup_first(self) -> None:
        order: list[str] = []
        entered = asyncio.Event()
        hold = asyncio.Event()

        async def handler(_note: Note) -> None:
            entered.set()
            try:
                await hold.wait()
            finally:
                order.append("cleaned")

        runtime = InProcessRuntime(Note, handler)
        await runtime.start()
        wake = asyncio.create_task(runtime.wake(_payload("held")))
        await entered.wait()

        async def finish(label: str) -> None:
            try:
                await runtime.stop()
            finally:
                order.append(label)

        returned = asyncio.create_task(finish("returned"))
        cancelled = asyncio.create_task(finish("cancelled"))
        await asyncio.sleep(0)
        cancelled.cancel()
        results = await asyncio.gather(
            wake, returned, cancelled, return_exceptions=True
        )

        assert isinstance(results[0], LifecycleError)
        assert results[1] is None
        assert isinstance(results[2], asyncio.CancelledError)
        assert order[0] == "cleaned"
        assert sorted(order[1:]) == ["cancelled", "returned"]
        with pytest.raises(LifecycleError):
            await runtime.wake(_payload("late"))

    async def test_stop_and_a_cancelled_wake_cancel_the_turn_once(self) -> None:
        entered = asyncio.Event()
        cleaning = asyncio.Event()
        release_cleanup = asyncio.Event()
        cancellations: list[asyncio.CancelledError] = []

        async def handler(_note: Note) -> None:
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError as error:
                cancellations.append(error)
                cleaning.set()
                await release_cleanup.wait()
                raise

        runtime = InProcessRuntime(Note, handler)
        await runtime.start()
        wake = asyncio.create_task(runtime.wake(_payload("held")))
        await entered.wait()
        wake.cancel()
        await cleaning.wait()

        reached_stop = asyncio.Event()

        async def call_stop() -> None:
            reached_stop.set()
            await runtime.stop()

        stopping = asyncio.create_task(call_stop())
        await reached_stop.wait()
        assert (wake.done(), stopping.done(), len(cancellations)) == (False, False, 1)
        release_cleanup.set()
        results = await asyncio.gather(wake, stopping, return_exceptions=True)

        assert isinstance(results[0], asyncio.CancelledError)
        assert results[1] is None
        assert len(cancellations) == 1
        with pytest.raises(LifecycleError):
            await runtime.wake(_payload("late"))
