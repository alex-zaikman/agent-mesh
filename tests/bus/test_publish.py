"""Published bytes are queued, and an empty subject or oversized payload is rejected."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.broker.server import HOST
from agentmesh.bus.client import DEFAULT_FLUSH_TIMEOUT, Message, connect
from agentmesh.bus.errors import InvalidSubject, PayloadTooLarge
from tests.toolkit.clients import OpenConnection, queued
from tests.toolkit.clock import loop_clock
from tests.toolkit.peers import (
    command_before_ping_peer,
    held_pong_peer,
    stalled_read_peer,
)
from tests.toolkit.processes import HUNG_TEST_GUARD


async def _publish_then_leave(
    url: str,
    subject: str,
    filler: bytes,
    marker: bytes,
    paused: asyncio.Event,
    queued: asyncio.Event,
) -> None:
    async with connect(url, reconnect=False) as client:
        await client.publish(subject, filler)
        await paused.wait()
        await client.publish(subject, marker)
        queued.set()


class TestPublish:
    async def test_published_bytes_are_queued_on_another_connection(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"hello", reply=None)

        async with connections() as publisher, connections() as subscriber:
            incoming = await subscriber.subscribe(sent.subject)
            await subscriber.flush()
            await publisher.publish(sent.subject, sent.payload)
            await connections.caught_up(publisher, subscriber)

            assert await queued(incoming) == (sent,)

    async def test_reply_subject_is_delivered_with_the_payload(
        self, connections: OpenConnection
    ) -> None:
        sent = Message(subject="events.build", payload=b"hello", reply="inbox.reply")

        async with connections() as publisher, connections() as subscriber:
            incoming = await subscriber.subscribe(sent.subject)
            await subscriber.flush()
            await publisher.publish(sent.subject, sent.payload, reply=sent.reply)
            await connections.caught_up(publisher, subscriber)

            assert await queued(incoming) == (sent,)

    async def test_flush_waits_until_the_server_answers(self) -> None:
        async with (
            held_pong_peer() as peer,
            asyncio.timeout(HUNG_TEST_GUARD),
            connect(f"nats://{HOST}:{peer.port}") as client,
        ):
            flushing = asyncio.create_task(client.flush())
            try:
                await peer.ping.wait()
                assert not flushing.done()
                peer.release.set()
                await flushing
            finally:
                if not flushing.done():
                    flushing.cancel()
                    try:
                        await flushing
                    except asyncio.CancelledError:
                        pass

    async def test_flush_writes_the_queued_command_before_its_ping(self) -> None:
        subject = "orders.paid"

        async with (
            command_before_ping_peer() as peer,
            asyncio.timeout(HUNG_TEST_GUARD),
            connect(f"nats://{HOST}:{peer.port}", reconnect=False) as client,
        ):
            await client.subscribe(subject)
            await client.flush()

        assert subject.encode() in peer.before_ping

    async def test_close_writes_a_publish_still_queued(self) -> None:
        subject = "events.build"
        marker = b"held"
        token = b"BLOCK"
        # Larger than a loopback receive window, so this publish stays in the
        # flusher's drain and the next one stays queued until close.
        filler = token + bytes(1024 * 1024 - len(token))

        async with stalled_read_peer(token) as peer, asyncio.timeout(HUNG_TEST_GUARD):
            queued_publish = asyncio.Event()
            leaving = asyncio.create_task(
                _publish_then_leave(
                    f"nats://{HOST}:{peer.port}",
                    subject,
                    filler,
                    marker,
                    peer.paused,
                    queued_publish,
                )
            )
            try:
                await queued_publish.wait()
                peer.release.set()
                await leaving
                await peer.finished.wait()
            finally:
                if not leaving.done():
                    leaving.cancel()
                    try:
                        await leaving
                    except asyncio.CancelledError:
                        pass

        assert marker in peer.received

    async def test_bounded_close_releases_transport_while_peer_is_stalled(self) -> None:
        subject = "events.build"
        token = b"BLOCK"
        filler = token + bytes(1024 * 1024 - len(token))
        async with stalled_read_peer(token) as peer, asyncio.timeout(HUNG_TEST_GUARD):
            try:
                with loop_clock() as clock:
                    async with connect(
                        f"nats://{HOST}:{peer.port}",
                        reconnect=False,
                        bounded_close=True,
                    ) as client:
                        await client.publish(subject, filler)
                        await peer.paused.wait()
                        await client.publish(subject, b"queued at close")
                        asyncio.get_running_loop().call_soon(
                            clock.advance, DEFAULT_FLUSH_TIMEOUT + 1
                        )
            finally:
                peer.release.set()
                await peer.finished.wait()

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
            await connections.caught_up(publisher, subscriber)

            assert await queued(incoming) == ()
