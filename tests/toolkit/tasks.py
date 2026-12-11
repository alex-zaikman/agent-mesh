"""Control one task's completion notification without replacing its work."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine, Iterator
from contextlib import contextmanager
from contextvars import Context, copy_context
from functools import partial


class CompletionGate:
    """Delay delivery of a completed task's callbacks until a scenario releases it."""

    def __init__(self) -> None:
        self.completed = asyncio.Event()
        self._pending: list[tuple[Callable[[], None], Context]] = []
        self._released = False
        self._selected = False

    def defer(
        self,
        callback: Callable[[asyncio.Future[object]], None],
        task: asyncio.Future[object],
    ) -> None:
        if self._released:
            callback(task)
            return
        self._pending.append((partial(callback, task), copy_context()))
        self.completed.set()

    def release(self) -> None:
        """Deliver notifications in their original contexts."""
        self._released = True
        loop = asyncio.get_running_loop()
        for callback, context in self._pending:
            loop.call_soon(callback, context=context)
        self._pending.clear()

    @contextmanager
    def hold_next_task(self) -> Iterator[None]:
        """Gate the next task scheduled by this caller via the public task factory."""
        loop = asyncio.get_running_loop()
        original = loop.get_task_factory()
        owner = asyncio.current_task()

        def factory(
            event_loop: asyncio.AbstractEventLoop,
            coroutine: Coroutine[object, object, object],
            **kwargs: object,
        ) -> asyncio.Task[object]:
            if not self._selected and asyncio.current_task() is owner:
                self._selected = True
                return DeferredDone(coroutine, gate=self, loop=event_loop, **kwargs)
            if original is not None:
                return original(event_loop, coroutine, **kwargs)
            return asyncio.Task(coroutine, loop=event_loop, **kwargs)

        loop.set_task_factory(factory)
        try:
            yield
        finally:
            loop.set_task_factory(original)


class DeferredDone(asyncio.Task[object]):
    """Finish normally and pass completion callbacks through a test gate."""

    def __init__(
        self,
        coroutine: Coroutine[object, object, object],
        *,
        gate: CompletionGate,
        **kwargs: object,
    ) -> None:
        super().__init__(coroutine, **kwargs)
        self._gate = gate

    def add_done_callback(
        self,
        callback: Callable[[asyncio.Future[object]], None],
        *,
        context: Context | None = None,
    ) -> None:
        super().add_done_callback(partial(self._gate.defer, callback), context=context)
