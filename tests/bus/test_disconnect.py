"""A killed server reports reconnecting or closed, and a closed client rejects publish."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
from collections.abc import Awaitable, Callable

import pytest

from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import ConnectionState, Message
from agentmesh.bus.errors import ConnectionClosed, Timeout
from tests.toolkit.clients import OpenConnection, caught_up
from tests.toolkit.logs import first_record
from tests.toolkit.processes import HUNG_TEST_GUARD

_NATS_CLIENT_LOG = logging.getLogger("nats.aio.client")


def _notice() -> tuple[
    list[ConnectionState],
    Callable[[ConnectionState], Awaitable[None]],
    asyncio.Event,
]:
    recorded: list[ConnectionState] = []
    disconnected = asyncio.Event()

    async def on_disconnect(state: ConnectionState) -> None:
        recorded.append(state)
        disconnected.set()

    return recorded, on_disconnect, disconnected


class TestDisconnect:
    async def test_killed_server_reports_reconnecting(
        self, connections: OpenConnection, nats_server: RunningServer
    ) -> None:
        recorded, on_disconnect, disconnected = _notice()

        async with connections(on_disconnect=on_disconnect):
            os.kill(nats_server.pid, signal.SIGKILL)
            async with asyncio.timeout(HUNG_TEST_GUARD):
                await disconnected.wait()

            assert recorded == [ConnectionState.RECONNECTING]

    async def test_killed_server_without_reconnect_closes_and_publish_raises(
        self, connections: OpenConnection, nats_server: RunningServer
    ) -> None:
        recorded, on_disconnect, disconnected = _notice()

        async with connections(reconnect=False, on_disconnect=on_disconnect) as client:
            os.kill(nats_server.pid, signal.SIGKILL)
            async with asyncio.timeout(HUNG_TEST_GUARD):
                await disconnected.wait()

            assert recorded == [ConnectionState.CLOSED]
            with pytest.raises(ConnectionClosed):
                await client.publish("events.build")

    async def test_flush_while_reconnecting_is_not_success(
        self, connections: OpenConnection, nats_server: RunningServer
    ) -> None:
        _, on_disconnect, disconnected = _notice()

        async with connections(on_disconnect=on_disconnect) as client:
            os.kill(nats_server.pid, signal.SIGKILL)
            async with asyncio.timeout(HUNG_TEST_GUARD):
                await disconnected.wait()

            with pytest.raises(Timeout):
                await client.flush()

    async def test_flush_after_close_is_closed(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as client:
            pass

        with pytest.raises(ConnectionClosed):
            await client.flush()

    async def test_leaving_after_a_buffered_publish_while_reconnecting_does_not_raise(
        self, connections: OpenConnection, nats_server: RunningServer
    ) -> None:
        _, on_disconnect, disconnected = _notice()

        async with connections(on_disconnect=on_disconnect) as client:
            os.kill(nats_server.pid, signal.SIGKILL)
            async with asyncio.timeout(HUNG_TEST_GUARD):
                await disconnected.wait()
            await client.publish("events.build", b"held")

    async def test_killed_server_without_a_callback_stays_quiet(
        self, connections: OpenConnection, nats_server: RunningServer
    ) -> None:
        async with connections() as client:
            with first_record(_NATS_CLIENT_LOG) as dropped:
                os.kill(nats_server.pid, signal.SIGKILL)
                async with asyncio.timeout(HUNG_TEST_GUARD):
                    await dropped.wait()

            with pytest.raises(Timeout):
                await client.flush()

    async def test_next_zero_returns_a_message_queued_before_close(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"held", reply=None)

        async with connections() as publisher:
            async with connections() as subscriber:
                incoming = await subscriber.subscribe(sent.subject)
                await subscriber.flush()
                await publisher.publish(sent.subject, sent.payload)
                await caught_up(publisher, subscriber)

            assert await incoming.next(timeout=0) == sent

    async def test_next_zero_on_a_closed_empty_subscription_is_closed(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as subscriber:
            incoming = await subscriber.subscribe("events.build")
            await subscriber.flush()

        with pytest.raises(ConnectionClosed):
            await incoming.next(timeout=0)
