"""Published bytes are queued, and an empty subject or oversized payload is rejected."""

from __future__ import annotations

import asyncio
import socket
import threading

import pytest

from agentmesh.broker.server import HOST
from agentmesh.bus.client import Message, connect
from agentmesh.bus.errors import InvalidSubject, PayloadTooLarge
from tests.toolkit.clients import OpenConnection, caught_up, queued
from tests.toolkit.peers import held_pong_peer
from tests.toolkit.processes import HUNG_TEST_GUARD


def _read_until(sock: socket.socket, marker: bytes) -> bytes:
    buf = b""
    while marker not in buf:
        chunk = sock.recv(65536)
        if chunk == b"":
            raise EOFError(buf)
        buf += chunk
    return buf


def _peek(sock: socket.socket) -> bytes:
    try:
        return sock.recv(65536, socket.MSG_PEEK | socket.MSG_DONTWAIT)
    except BlockingIOError, OSError:
        return b""


class TestPublish:
    async def test_published_bytes_are_queued_on_another_connection(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"hello", reply=None)

        async with connections() as publisher, connections() as subscriber:
            incoming = await subscriber.subscribe(sent.subject)
            await subscriber.flush()
            await publisher.publish(sent.subject, sent.payload)
            await caught_up(publisher, subscriber)

            assert await queued(incoming) == (sent,)

    async def test_reply_subject_is_delivered_with_the_payload(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"hello", reply="inbox.reply")

        async with connections() as publisher, connections() as subscriber:
            incoming = await subscriber.subscribe(sent.subject)
            await subscriber.flush()
            await publisher.publish(sent.subject, sent.payload, reply=sent.reply)
            await caught_up(publisher, subscriber)

            assert await queued(incoming) == (sent,)

    async def test_flush_waits_until_the_server_answers(self) -> None:
        async with (
            held_pong_peer() as peer,
            asyncio.timeout(HUNG_TEST_GUARD),
            connect(f"nats://{HOST}:{peer.port}") as client,
        ):
            flushing = asyncio.create_task(client.flush())
            await peer.ping.wait()
            assert not flushing.done()
            peer.release.set()
            await flushing

    async def test_flush_puts_the_queued_command_on_the_socket_before_pong(
        self,
    ) -> None:
        subject = b"orders.paid"
        ready = threading.Event()
        flush_done = threading.Event()
        read_done = threading.Event()
        client_closed = threading.Event()
        seen: dict[str, bytes | bool] = {"visible": False}

        def serve() -> None:
            listener = socket.socket()
            listener.bind((HOST, 0))
            listener.listen(1)
            seen["port"] = str(listener.getsockname()[1]).encode()
            ready.set()
            conn, _ = listener.accept()
            try:
                conn.settimeout(HUNG_TEST_GUARD)
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                conn.sendall(
                    b'INFO {"server_id":"peer","version":"2.15.3",'
                    b'"max_payload":1048576,"headers":true}\r\n'
                )
                _read_until(conn, b"PING\r\n")
                conn.sendall(b"PONG\r\n")
                first = conn.recv(65536)
                unread = _peek(conn)
                visible = subject in first or subject in unread
                if b"PING" not in first and b"PING" not in unread:
                    visible = visible or subject in _read_until(conn, b"PING\r\n")
                seen["visible"] = visible
                conn.sendall(b"PONG\r\n")
                flush_done.wait(HUNG_TEST_GUARD)
                read_done.set()
                client_closed.wait(HUNG_TEST_GUARD)
            finally:
                conn.close()
                listener.close()

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        assert ready.wait(HUNG_TEST_GUARD)
        try:
            async with connect(
                f"nats://{HOST}:{int(seen['port'])}", reconnect=False
            ) as client:
                await client.subscribe(subject.decode())
                await client.flush()
                flush_done.set()
                assert await asyncio.to_thread(read_done.wait, HUNG_TEST_GUARD)
        finally:
            client_closed.set()
            flush_done.set()
            await asyncio.to_thread(thread.join, HUNG_TEST_GUARD)

        assert seen["visible"] is True

    async def test_close_delivers_a_publish_that_was_not_flushed(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"held", reply=None)

        async with connections() as subscriber:
            incoming = await subscriber.subscribe(sent.subject)
            await subscriber.flush()
            async with connections() as publisher:
                await publisher.publish(sent.subject, sent.payload)

            assert await incoming.next(timeout=HUNG_TEST_GUARD) == sent

    async def test_empty_subject_is_rejected_on_publish(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as client:
            with pytest.raises(InvalidSubject):
                await client.publish("")

    async def test_empty_subject_is_rejected_on_subscribe(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as client:
            with pytest.raises(InvalidSubject):
                await client.subscribe("")

    async def test_payload_larger_than_max_payload_is_rejected_and_not_queued(
        self, connections: OpenConnection
    ) -> None:
        async with connections() as publisher, connections() as subscriber:
            incoming = await subscriber.subscribe("events.build")
            await subscriber.flush()
            oversized = b"x" * (publisher.max_payload + 1)
            with pytest.raises(PayloadTooLarge):
                await publisher.publish("events.build", oversized)
            await caught_up(publisher, subscriber)

            assert await queued(incoming) == ()
