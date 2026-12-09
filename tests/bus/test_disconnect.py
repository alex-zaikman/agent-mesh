"""A killed server reports reconnecting or closed, and a closed client rejects publish."""

from __future__ import annotations

import asyncio
import os
import signal

import pytest

from agentmesh.broker.server import RunningServer
from agentmesh.bus.client import ConnectionState
from agentmesh.bus.errors import ConnectionClosed
from tests.toolkit.clients import OpenConnection
from tests.toolkit.processes import HUNG_TEST_GUARD


class TestDisconnect:
    async def test_killed_server_reports_reconnecting(
        self, connections: OpenConnection, nats_server: RunningServer
    ) -> None:
        recorded: list[ConnectionState] = []
        disconnected = asyncio.Event()

        async def on_disconnect(state: ConnectionState) -> None:
            recorded.append(state)
            disconnected.set()

        async with connections(on_disconnect=on_disconnect):
            os.kill(nats_server.pid, signal.SIGKILL)
            async with asyncio.timeout(HUNG_TEST_GUARD):
                await disconnected.wait()

            assert recorded == [ConnectionState.RECONNECTING]

    async def test_killed_server_without_reconnect_closes_and_publish_raises(
        self, connections: OpenConnection, nats_server: RunningServer
    ) -> None:
        recorded: list[ConnectionState] = []
        disconnected = asyncio.Event()

        async def on_disconnect(state: ConnectionState) -> None:
            recorded.append(state)
            disconnected.set()

        async with connections(reconnect=False, on_disconnect=on_disconnect) as client:
            os.kill(nats_server.pid, signal.SIGKILL)
            async with asyncio.timeout(HUNG_TEST_GUARD):
                await disconnected.wait()

            assert recorded == [ConnectionState.CLOSED]
            with pytest.raises(ConnectionClosed):
                await client.publish("events.build")
