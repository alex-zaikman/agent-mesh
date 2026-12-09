"""Connections to a test's server, and a check that earlier publishes are queued."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any
from uuid import uuid4

import pytest

from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import Connection, Message, Subscription, connect
from agentmesh.bus.errors import Timeout
from tests.toolkit.processes import HUNG_TEST_GUARD

# Marker subject and subscription for each connection opened here, dropped when
# its block ends. Keyed by identity so `caught_up` can find them.
_markers: dict[int, tuple[str, Subscription]] = {}

type OpenConnection = Callable[..., AbstractAsyncContextManager[Connection]]


@pytest.fixture
async def connections(nats_server: RunningServer) -> OpenConnection:
    """Return a context manager that connects to this test's server."""

    @asynccontextmanager
    async def connect_to_server(**kwargs: Any) -> AsyncIterator[Connection]:
        async with connect(nats_server.url, **kwargs) as connection:
            subject = f"kit.{uuid4().hex}"
            subscription = await connection.subscribe(subject)
            await connection.flush()
            _markers[id(connection)] = (subject, subscription)
            try:
                yield connection
            finally:
                del _markers[id(connection)]

    return connect_to_server


async def caught_up(publisher: Connection, *subscribers: Connection) -> None:
    """Publish a marker to each subscriber, then wait until each marker is queued.

    Every marker is published before any wait, so one subscriber cannot hold
    the next marker back. A marker that arrives was sent after this publisher's
    earlier messages, which are already queued ahead of it.
    """
    markers = [_markers[id(subscriber)] for subscriber in subscribers]
    for subject, _subscription in markers:
        await publisher.publish(subject, b"")
    for _subject, subscription in markers:
        await subscription.next(timeout=HUNG_TEST_GUARD)


async def queued(subscription: Subscription) -> tuple[Message, ...]:
    """Return the messages already waiting on `subscription`."""
    waiting: list[Message] = []
    while True:
        try:
            waiting.append(await subscription.next(timeout=0))
        except Timeout:
            return tuple(waiting)
