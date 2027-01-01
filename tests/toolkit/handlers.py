"""Hold a handler or observe a Team request consumed while it waits."""

from __future__ import annotations

import asyncio

import pytest

from tachles.contract.conversation import Kind


async def wait_for_request(
    capsys: pytest.CaptureFixture[str], recipient: str, text: str
) -> None:
    """Wait for a claimed request in a Team transcript."""
    marker = f"→ {recipient} {Kind.REQUEST} {text}"
    while marker not in capsys.readouterr().out:
        await asyncio.sleep(0)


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
