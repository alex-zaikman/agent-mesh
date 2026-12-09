"""Gates on log records, for tests that must act at the moment one is logged."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Iterator


class _Gate(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.logged = asyncio.Event()

    def emit(self, record: logging.LogRecord) -> None:
        self.logged.set()


@contextlib.contextmanager
def first_record(logger: logging.Logger) -> Iterator[asyncio.Event]:
    """Yield an event that is set when `logger` emits its first record."""
    gate = _Gate()
    logger.addHandler(gate)
    try:
        yield gate.logged
    finally:
        logger.removeHandler(gate)
