"""Registers the toolkit's fixtures for the whole suite."""

from __future__ import annotations

import pytest

# Pressure tests can import the capture before its fixture plugin is loaded.
pytest.register_assert_rewrite("tests.toolkit.telemetry")

# `ports` comes first: other plugins import it, and pytest can rewrite its
# assertions only if it registers the module before anything imports it.
pytest_plugins = [
    "tests.toolkit.ports",
    "pytester",
    "tests.toolkit.environment",
    "tests.toolkit.databases",
    "tests.toolkit.executables",
    "tests.toolkit.servers",
    "tests.toolkit.meshes",
    "tests.toolkit.daemons",
    "tests.toolkit.clients",
    "tests.toolkit.streams",
    "tests.toolkit.managed",
    "tests.toolkit.placements",
]
