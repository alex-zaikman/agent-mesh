"""One turn at a time, and one shutdown that every waiter joins."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from enum import Enum, auto
from types import TracebackType
from typing import Self

from agentmesh.runtimes.errors import LifecycleError

type Turn = Callable[[str], Coroutine[object, object, None]]


class _Phase(Enum):
    NEW = auto()
    READY = auto()
    BUSY = auto()
    STOPPING = auto()
    STOPPED = auto()


class Lifecycle:
    """Admit one turn, and close admission before shutdown waits."""

    def __init__(self, turn: Turn) -> None:
        self._turn = turn
        self._phase = _Phase.NEW
        self._active: asyncio.Task[None] | None = None
        self._cancel_sent = False
        self._stop_initiated = False
        self._shutdown: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._phase is not _Phase.NEW:
            raise LifecycleError("runtime cannot start")
        self._phase = _Phase.READY

    async def wake(self, payload: str) -> None:
        if self._phase is not _Phase.READY:
            raise LifecycleError("runtime is not accepting a turn")
        self._phase = _Phase.BUSY
        self._cancel_sent = False
        task = asyncio.create_task(self._turn(payload))
        self._active = task
        try:
            await _drive(task, self._cancel_active, self._stopped_turn)
        finally:
            self._active = None
            if self._phase is _Phase.BUSY:
                self._phase = _Phase.READY

    def _cancel_active(self) -> None:
        task = self._active
        if task is None or self._cancel_sent:
            return
        self._cancel_sent = True
        task.cancel()

    def _stopped_turn(self) -> bool:
        return self._stop_initiated

    async def stop(self) -> None:
        if self._shutdown is None:
            # Close admission before this call can suspend.
            self._phase = _Phase.STOPPING
            self._stop_initiated = True
            self._cancel_active()
            self._shutdown = asyncio.create_task(self._close())
        await _join(self._shutdown)

    async def __aenter__(self) -> Self:
        """Start this runtime and return it."""
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Stop this runtime without hiding the block's outcome."""
        await self.stop()

    async def _close(self) -> None:
        try:
            active = self._active
            if active is not None:
                await _join_quiet(active)
        finally:
            self._phase = _Phase.STOPPED


async def _drive(
    task: asyncio.Task[None],
    cancel: Callable[[], None],
    stopped_turn: Callable[[], bool],
) -> None:
    """Wait for `task`. A cancelled caller cancels it once, then waits."""
    captured: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            captured = error
            cancel()
    failure = _failure(task)
    # `shield` also fails when the turn itself is cancelled. That belongs to
    # this caller only when the wake task was cancelled.
    if captured is not None:
        if stopped_turn() and not _caller_cancelled():
            raise LifecycleError("runtime stopped during the turn")
        raise captured
    if failure is not None:
        raise failure
    if task.cancelled():
        raise LifecycleError("runtime stopped during the turn")


def _caller_cancelled() -> bool:
    current = asyncio.current_task()
    return current is not None and current.cancelling() != 0


def _failure(task: asyncio.Task[None]) -> BaseException | None:
    if task.cancelled():
        return None
    return task.exception()


async def _join(task: asyncio.Task[None]) -> None:
    """Wait until `task` finishes. A cancelled waiter stays until then."""
    captured: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            captured = error
    task.result()
    if captured is not None:
        raise captured


async def _join_quiet(task: asyncio.Task[None]) -> None:
    """Wait until `task` finishes and retrieve its outcome without raising it."""
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            continue
    if not task.cancelled():
        task.exception()
