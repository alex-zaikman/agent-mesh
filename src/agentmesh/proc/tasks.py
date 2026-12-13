"""Utilities for owned background tasks."""

import asyncio
from asyncio import Future
from collections.abc import Callable


def retrieve_failure[T](task: Future[T]) -> None:
    """Retrieve a settled result so an abandoned waiter leaves no warning."""
    if not task.cancelled():
        task.exception()


async def run_blocking[**P, T](
    operation: Callable[P, T], *args: P.args, **kwargs: P.kwargs
) -> T:
    """Drain a submitted worker before cancellation releases its owner."""
    return await join_shutdown(
        asyncio.create_task(asyncio.to_thread(operation, *args, **kwargs))
    )


async def join_shutdown[T](task: asyncio.Task[T]) -> T:
    """Wait until `task` finishes. A cancelled waiter stays until then."""
    captured: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            captured = error
    result = task.result()
    if captured is not None:
        raise captured
    return result
