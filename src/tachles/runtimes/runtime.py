"""The turn interface shared by every way of running an agent."""

from __future__ import annotations

from types import TracebackType
from typing import Protocol, Self


class Runtime(Protocol):
    """Start, wake, and stop one agent."""

    async def start(self) -> None:
        """Allow turns."""

    async def wake(self, payload: str) -> None:
        """Run one turn to completion with `payload`."""

    async def stop(self) -> None:
        """Cancel the active turn, wait for cleanup, and refuse later turns."""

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
