"""Fixtures that set a process's environment for one test, then restore it."""

from __future__ import annotations

import os

import pytest

from agentmesh.settings.logs import LogSettings
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.settings.wire import WireSettings

WIRE_UNKNOWN_FIELDS = WireSettings.env_var("unknown_fields")
LOG_LEVEL = LogSettings.env_var("level")
LOG_FORMAT = LogSettings.env_var("format")


def _drop_env(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    """Remove `name` however it is capitalized.

    Variable lookup folds case, and a shell may export the upper-case spelling.
    """
    folded = name.lower()
    for key in list(os.environ):
        if key.lower() == folded:
            monkeypatch.delenv(key, raising=False)


@pytest.fixture
def wire_unknown_fields(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Set the unknown-field variable to the test's parameter; `None` unsets it."""
    _drop_env(monkeypatch, WIRE_UNKNOWN_FIELDS)
    value = getattr(request, "param", None)
    if value is not None:
        monkeypatch.setenv(WIRE_UNKNOWN_FIELDS, value)


@pytest.fixture(autouse=True)
def cleared_log_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Drop log variables so a developer's shell cannot change a test."""
    _drop_env(monkeypatch, LOG_LEVEL)
    _drop_env(monkeypatch, LOG_FORMAT)


@pytest.fixture(autouse=True)
def cleared_sidecar_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the host's sidecar tuning out of the test suite."""
    for field in SidecarSettings.model_fields:
        _drop_env(monkeypatch, SidecarSettings.env_var(field))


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
