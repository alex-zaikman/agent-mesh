"""Fixtures that give a test a loopback port: free, or held by another socket."""

from __future__ import annotations

import socket
from collections.abc import Iterator

import pytest

from agentmesh.broker.server import HOST

# Asks the operating system for any free port.
ANY_FREE_PORT = 0


@pytest.fixture
def free_port() -> int:
    return available_port()


def available_port() -> int:
    """Return a port nothing listens on."""
    with socket.socket() as probe:
        probe.bind((HOST, ANY_FREE_PORT))
        return probe.getsockname()[1]


@pytest.fixture
def held_port() -> Iterator[int]:
    """Return a port another socket listens on for the length of the test."""
    with socket.socket() as holder:
        holder.bind((HOST, ANY_FREE_PORT))
        holder.listen()
        yield holder.getsockname()[1]
