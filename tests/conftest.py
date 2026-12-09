"""Registers the toolkit's fixtures for the whole suite."""

from __future__ import annotations

pytest_plugins = [
    "tests.toolkit.environment",
    "tests.toolkit.executables",
    "tests.toolkit.ports",
    "tests.toolkit.servers",
]
