"""Fixtures that set a process's environment for one test, then restore it."""

from __future__ import annotations

import pytest

WIRE_UNKNOWN_FIELDS = "AGENTMESH_WIRE_UNKNOWN_FIELDS"


@pytest.fixture
def wire_unknown_fields(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Set the unknown-field variable to the test's parameter; `None` unsets it."""
    monkeypatch.delenv(WIRE_UNKNOWN_FIELDS, raising=False)
    value = getattr(request, "param", None)
    if value is not None:
        monkeypatch.setenv(WIRE_UNKNOWN_FIELDS, value)
