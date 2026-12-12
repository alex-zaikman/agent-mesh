"""Set up scoped broker grants for sidecar integration tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from agentmesh.broker.server import RunningServer
from agentmesh.sidecar.tasks import Tasks, open_tasks
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.sidecars import Sidecars


@pytest.fixture(autouse=True)
async def guard() -> AsyncIterator[None]:
    """Fail a hung scenario without using its deadline as evidence."""
    async with asyncio.timeout(HUNG_TEST_GUARD):
        yield


@pytest.fixture
async def owner() -> AsyncIterator[Tasks]:
    async with open_tasks() as tasks:
        yield tasks


@pytest.fixture
def sidecars(nats_server: RunningServer, owner: Tasks) -> Sidecars:
    """Prepare the test server to issue agent credentials."""
    return Sidecars(nats_server, owner)
