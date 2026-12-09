"""Fixtures for log settings and for restoring the root logger."""

from __future__ import annotations

import logging
from collections.abc import Iterator

import pytest

LOG_LEVEL = "AGENTMESH_LOG_LEVEL"
LOG_FORMAT = "AGENTMESH_LOG_FORMAT"


@pytest.fixture(autouse=True)
def cleared_log_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Drop log variables so a developer's shell cannot change a test."""
    monkeypatch.delenv(LOG_LEVEL, raising=False)
    monkeypatch.delenv(LOG_FORMAT, raising=False)


@pytest.fixture
def log_environment(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    cleared_log_environment: None,
) -> None:
    """Set the log variables to the test's `(level, format)` pair.

    `None` leaves that variable unset. An empty string sets it empty.
    """
    level, style = getattr(request, "param", (None, None))
    for name, value in ((LOG_LEVEL, level), (LOG_FORMAT, style)):
        if value is not None:
            monkeypatch.setenv(name, value)


@pytest.fixture
def restored_root_logger() -> Iterator[None]:
    """Put the root logger's level back and drop handlers a test added."""
    root = logging.getLogger()
    level = root.level
    yield
    for handler in root.handlers[:]:
        root.removeHandler(handler)
        handler.close()
    root.setLevel(level)
