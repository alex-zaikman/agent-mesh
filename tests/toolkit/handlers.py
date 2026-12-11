"""A handler a runtime test can hold open."""

from __future__ import annotations

import asyncio


class Hold[ModelT]:
    """Accept one model at a time and wait until released or cancelled."""

    def __init__(self) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.finished = asyncio.Event()
        self.entries = 0
        self.cancellations = 0

    async def __call__(self, _model: ModelT) -> None:
        self.entries += 1
        self.entered.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.cancellations += 1
            raise
        finally:
            self.finished.set()
