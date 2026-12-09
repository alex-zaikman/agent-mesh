"""Fixtures that set a process's environment for one test, then restore it."""

from __future__ import annotations

import pytest

WIRE_UNKNOWN_FIELDS = "AGENTMESH_WIRE_UNKNOWN_FIELDS"
LOG_LEVEL = "AGENTMESH_LOG_LEVEL"
LOG_FORMAT = "AGENTMESH_LOG_FORMAT"


@pytest.fixture
def wire_unknown_fields(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Set the unknown-field variable to the test's parameter; `None` unsets it."""
    monkeypatch.delenv(WIRE_UNKNOWN_FIELDS, raising=False)
    value = getattr(request, "param", None)
    if value is not None:
        monkeypatch.setenv(WIRE_UNKNOWN_FIELDS, value)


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
