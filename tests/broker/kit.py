"""Peers and checks for broker permission tests."""

from __future__ import annotations

from agentmesh.broker.server import RunningServer, ServerLog

_PUBLISH_VIOLATION = "Publish Violation - Subject"


def publish_violation(log: ServerLog, start: int, subject: str) -> bool:
    """Return whether `subject` was refused in the server log after `start`."""
    return any(
        _PUBLISH_VIOLATION in line and subject in line for line in log.since(start)
    )


def listening(server: RunningServer) -> str:
    """Return the URL tests pass to `connect`."""
    return server.url
