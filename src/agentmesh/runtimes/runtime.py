"""The turn interface shared by every way of running an agent."""

from __future__ import annotations

from typing import Protocol


class Runtime(Protocol):
    """Start, wake, and stop one agent."""

    async def start(self) -> None:
        """Allow turns."""

    async def wake(self, payload: str) -> None:
        """Run one turn to completion with `payload`."""

    async def stop(self) -> None:
        """Cancel the active turn, wait for cleanup, and refuse later turns."""
