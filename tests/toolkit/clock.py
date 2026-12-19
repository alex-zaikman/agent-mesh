"""Controlled clocks for testing task and asyncio deadlines."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, tzinfo


@dataclass
class Clock:
    """Supply the current time from the test scenario."""

    now: datetime

    def __call__(self, timezone: tzinfo) -> datetime:
        return self.now.astimezone(timezone)


@dataclass
class EpochClock:
    """Supply epoch seconds for a task deadline the test advances."""

    now: float

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        """Move the task clock forward without waiting."""
        self.now += seconds


@contextmanager
def loop_clock() -> Iterator[LoopClock]:
    """Control asyncio deadlines while the real loop still drives local I/O."""
    loop = asyncio.get_running_loop()
    original = loop.time
    clock = LoopClock(original)
    loop.time = clock
    try:
        yield clock
    finally:
        loop.time = original


@dataclass
class LoopClock:
    """Add a test-controlled offset to the event loop's monotonic clock."""

    monotonic: Callable[[], float]
    offset: float = 0

    def __call__(self) -> float:
        return self.monotonic() + self.offset

    def advance(self, seconds: float) -> None:
        """Advance the loop's deadlines on its next iteration."""
        self.offset += seconds
