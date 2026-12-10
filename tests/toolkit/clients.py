"""Connections to a test's server, and a check that earlier publishes are queued."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, Protocol
from uuid import uuid4

import pytest

from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import Connection, Message, Subscription, connect
from agentmesh.bus.errors import Timeout
from tests.toolkit.processes import HUNG_TEST_GUARD


class OpenConnection(Protocol):
    """A test's connections, and the markers those connections subscribe to."""

    def __call__(self, **kwargs: Any) -> AbstractAsyncContextManager[Connection]: ...

    async def caught_up(
        self, publisher: Connection, *subscribers: Connection
    ) -> None: ...


class Connections:
    """Connections to one test's server, with that test's caught-up markers."""

    def __init__(self, url: str) -> None:
        self._url = url
        self._markers: dict[int, tuple[str, Subscription]] = {}

    @asynccontextmanager
    async def __call__(self, **kwargs: Any) -> AsyncIterator[Connection]:
        async with connect(self._url, **kwargs) as connection:
            subject = f"kit.{uuid4().hex}"
            subscription = await connection.subscribe(subject)
            await connection.flush()
            self._markers[id(connection)] = (subject, subscription)
            try:
                yield connection
            finally:
                del self._markers[id(connection)]

    async def caught_up(self, publisher: Connection, *subscribers: Connection) -> None:
        """Publish a marker to each subscriber, then wait until each marker is queued.

        Every marker is published before any wait, so one subscriber cannot hold
        the next marker back. A marker that arrives was sent after this publisher's
        earlier messages, which are already queued ahead of it.
        """
        markers = [self._markers[id(subscriber)] for subscriber in subscribers]
        for subject, _subscription in markers:
            await publisher.publish(subject, b"")
        for _subject, subscription in markers:
            await subscription.next(timeout=HUNG_TEST_GUARD)


@pytest.fixture
def connections(nats_server: RunningServer) -> OpenConnection:
    """Return connections to this test's server."""
    return Connections(nats_server.url)


async def carried(
    subscription: Subscription, marker: bytes, *, timeout: float
) -> tuple[Message, ...]:
    """Return payloads that arrived on `subscription` before `marker`."""
    found: list[Message] = []
    while True:
        message = await subscription.next(timeout=timeout)
        if message.payload == marker:
            return tuple(found)
        found.append(message)


async def queued(subscription: Subscription) -> tuple[Message, ...]:
    """Return the messages already waiting on `subscription`."""
    waiting: list[Message] = []
    while True:
        try:
            waiting.append(await subscription.next(timeout=0))
        except Timeout:
            return tuple(waiting)
