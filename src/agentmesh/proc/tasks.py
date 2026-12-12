"""Utilities for owned background tasks."""

from asyncio import Future


def retrieve_failure[T](task: Future[T]) -> None:
    """Retrieve a settled result so an abandoned waiter leaves no warning."""
    if not task.cancelled():
        task.exception()
