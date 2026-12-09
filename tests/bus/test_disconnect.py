"""A killed server reports reconnecting or closed, and a closed client rejects publish."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import socket
import struct
import threading
from collections.abc import Awaitable, Callable

import pytest

from agentmesh.broker.server import HOST, RunningServer
from agentmesh.bus.client import ConnectionState, Message, connect
from agentmesh.bus.errors import ConnectionClosed, Timeout
from tests.toolkit.clients import OpenConnection, caught_up
from tests.toolkit.logs import first_record
from tests.toolkit.processes import HUNG_TEST_GUARD

_NATS_CLIENT_LOG = logging.getLogger("nats.aio.client")


def _read_until(sock: socket.socket, marker: bytes) -> bytes:
    buf = b""
    while marker not in buf:
        chunk = sock.recv(65536)
        if chunk == b"":
            raise EOFError(buf)
        buf += chunk
    return buf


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
        async with connections():
            with first_record(_NATS_CLIENT_LOG) as dropped:
                os.kill(nats_server.pid, signal.SIGKILL)
                async with asyncio.timeout(HUNG_TEST_GUARD):
                    await dropped.wait()

            assert dropped.is_set()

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

    async def test_close_after_a_reset_with_a_queued_publish_does_not_raise(
        self,
    ) -> None:
        ready = threading.Event()
        peer, client_end = socket.socketpair()
        seen: dict[str, socket.socket | int] = {"peer": peer}

        def serve() -> None:
            listener = socket.socket()
            listener.bind((HOST, 0))
            listener.listen(1)
            seen["port"] = listener.getsockname()[1]
            ready.set()
            conn, _ = listener.accept()
            try:
                conn.sendall(
                    b'INFO {"server_id":"peer","version":"2.15.3",'
                    b'"max_payload":1048576,"headers":true}\r\n'
                )
                _read_until(conn, b"PING\r\n")
                conn.sendall(b"PONG\r\n")
                peer.recv(1)
                conn.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
                )
                conn.close()
                peer.send(b"k")
                peer.recv(1)
            finally:
                listener.close()

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        assert ready.wait(HUNG_TEST_GUARD)
        try:
            async with connect(f"nats://{HOST}:{seen['port']}") as client:
                await client.publish("events.build", b"held")
                client_end.send(b"x")
                assert await asyncio.to_thread(client_end.recv, 1) == b"k"
        finally:
            client_end.send(b"q")
            await asyncio.to_thread(thread.join, HUNG_TEST_GUARD)
            client_end.close()
            peer.close()
