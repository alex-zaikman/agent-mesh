"""Gates on log records, for tests that must act at the moment one is logged."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Iterator


class Gate(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.logged = asyncio.Event()

    def emit(self, record: logging.LogRecord) -> None:
        self.logged.set()


@contextlib.contextmanager
def first_record(logger: logging.Logger) -> Iterator[asyncio.Event]:
    """Yield an event that is set when `logger` emits its first record."""
    gate = Gate()
    logger.addHandler(gate)
    try:
        yield gate.logged
    finally:
        logger.removeHandler(gate)


LIBRARY_LOGGER = "agentmesh"


class Queued(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.records: asyncio.Queue[logging.LogRecord] = asyncio.Queue()

    def emit(self, record: logging.LogRecord) -> None:
        self.records.put_nowait(record)


@contextlib.contextmanager
def warnings() -> Iterator[asyncio.Queue[logging.LogRecord]]:
    """Queue every warning the library logs while the block runs."""
    handler = Queued()
    logger = logging.getLogger(LIBRARY_LOGGER)
    logger.addHandler(handler)
    try:
        yield handler.records
    finally:
        logger.removeHandler(handler)


def summary(record: logging.LogRecord) -> tuple[str, str, bool]:
    """Return the logger, the message, and whether a traceback is attached."""
    return record.name, record.getMessage(), record.exc_info is not None


def drain(logged: asyncio.Queue[logging.LogRecord]) -> list[tuple[str, str, bool]]:
    """Summarize every record queued so far."""
    return [summary(logged.get_nowait()) for _ in range(logged.qsize())]
