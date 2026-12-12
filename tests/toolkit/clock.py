"""A controlled wall clock for testing task deadlines."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, tzinfo


@dataclass
class Clock:
    """Supply the current time from the test scenario."""

    now: datetime

    def __call__(self, timezone: tzinfo) -> datetime:
        return self.now.astimezone(timezone)
