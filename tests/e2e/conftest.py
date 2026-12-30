"""Set up scoped broker grants for sidecar integration tests."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncIterator
from functools import wraps

import pytest

from agentmesh.broker.server import RunningServer
from agentmesh.sidecar.tasks import Tasks, open_tasks
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.sidecars import Sidecars


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_call(item: pytest.Item) -> None:
    """Start the timeout in the test task. Async fixtures run in separate tasks."""
    if not isinstance(item, pytest.Function) or not inspect.iscoroutinefunction(
        item.obj
    ):
        return

    test = item.obj

    @wraps(test)
    async def guarded(**kwargs: object) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            await test(**kwargs)

    item.obj = guarded


@pytest.fixture
async def owner() -> AsyncIterator[Tasks]:
    async with open_tasks() as tasks:
        yield tasks


@pytest.fixture
def sidecars(nats_server: RunningServer, owner: Tasks) -> Sidecars:
    """Prepare the test server to issue agent credentials."""
    return Sidecars(nats_server, owner)
