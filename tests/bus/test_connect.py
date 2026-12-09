"""A client connects to an open server and closes when its block ends."""

from __future__ import annotations

import asyncio
import json

import pytest

from agentmesh.broker.server import HOST
from agentmesh.bus.client import ConnectionState, connect
from agentmesh.bus.errors import ConnectionClosed, ConnectionFailed
from tests.toolkit.clients import OpenConnection
from tests.toolkit.peers import accepted_peer, rejecting_peer
from tests.toolkit.processes import HUNG_TEST_GUARD

# The maximum payload an unconfigured server reports.
SERVER_MAX_PAYLOAD = 1024 * 1024


class TestConnect:
    async def test_connected_client_reports_the_servers_max_payload(self) -> None:
        limit = 17
        async with (
            accepted_peer(limit) as port,
            connect(f"nats://{HOST}:{port}") as client,
        ):
            assert client.max_payload == limit

    async def test_leaving_the_block_does_not_call_on_disconnect_and_publish_raises(
        self, connections: OpenConnection
    ) -> None:
        recorded: list[ConnectionState] = []

        async def on_disconnect(state: ConnectionState) -> None:
            recorded.append(state)

        async with connections(on_disconnect=on_disconnect) as client:
            pass

        assert recorded == []
        with pytest.raises(ConnectionClosed):
            await client.publish("events.build")

    async def test_connecting_to_a_closed_port_raises_connection_failed_without_on_disconnect(
        self, free_port: int
    ) -> None:
        recorded: list[ConnectionState] = []

        async def on_disconnect(state: ConnectionState) -> None:
            recorded.append(state)

        async with asyncio.timeout(HUNG_TEST_GUARD):
            with pytest.raises(ConnectionFailed):
                async with connect(
                    f"nats://{HOST}:{free_port}", on_disconnect=on_disconnect
                ):
                    pass

        assert recorded == []

    @pytest.mark.parametrize(
        "credentials",
        [
            pytest.param({"user": "reader", "password": "open"}, id="user-password"),
            pytest.param({"token": "open"}, id="token"),
        ],
    )
    async def test_supplied_credentials_connect_to_the_open_server(
        self, connections: OpenConnection, credentials: dict[str, str]
    ) -> None:
        async with connections(**credentials) as client:
            assert client.max_payload == SERVER_MAX_PAYLOAD

    async def test_rejected_handshake_closes_the_socket_before_the_error_is_held(
        self,
    ) -> None:
        async with rejecting_peer() as handshake, asyncio.timeout(HUNG_TEST_GUARD):
            with pytest.raises(ConnectionFailed, match="Authorization Violation"):
                async with connect(f"nats://{HOST}:{handshake.port}", token="nope"):
                    pass
            async with asyncio.timeout(HUNG_TEST_GUARD):
                await handshake.closed.wait()

    @pytest.mark.parametrize(
        ("credentials", "sent"),
        [
            pytest.param(
                {"user": "reader", "password": "open"},
                {"user": "reader", "pass": "open"},
                id="user-password",
            ),
            pytest.param({"token": "open"}, {"auth_token": "open"}, id="token"),
        ],
    )
    async def test_supplied_credentials_are_in_the_connect_command(
        self, credentials: dict[str, str], sent: dict[str, str]
    ) -> None:
        async with rejecting_peer() as handshake, asyncio.timeout(HUNG_TEST_GUARD):
            with pytest.raises(ConnectionFailed):
                async with connect(f"nats://{HOST}:{handshake.port}", **credentials):
                    pass

        line = next(
            part
            for part in handshake.command.split(b"\r\n")
            if part.startswith(b"CONNECT ")
        )
        options = json.loads(line.removeprefix(b"CONNECT "))
        assert {key: options[key] for key in sent} == sent
        assert {"user", "pass", "auth_token"}.isdisjoint(options.keys() - sent.keys())
