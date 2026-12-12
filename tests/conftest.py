"""Registers the toolkit's fixtures for the whole suite."""

from __future__ import annotations

# `ports` comes first: other plugins import it, and pytest can rewrite its
# assertions only if it registers the module before anything imports it.
pytest_plugins = [
    "tests.toolkit.ports",
    "tests.toolkit.environment",
    "tests.toolkit.databases",
    "tests.toolkit.executables",
    "tests.toolkit.servers",
    "tests.toolkit.meshes",
    "tests.toolkit.daemons",
    "tests.toolkit.clients",
    "tests.toolkit.streams",
]
