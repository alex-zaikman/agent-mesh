"""Cancel queued writes and recover from a peer lost under backpressure."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.bridge.errors import BridgeClosed, BridgeProtocolError, SendUnconfirmed
from agentmesh.contract.protocol import MAX_FRAME_BYTES, Wait, encode_frame
from tests.toolkit.bridgepeer import SidecarPeer
from tests.toolkit.messages import a_delivery, a_send, a_sent, sized
from tests.toolkit.processes import guard_process_test


class TestBackpressure:
    @guard_process_test
    async def test_cancellation_before_write_leaves_the_socket_usable(
        self, peer: SidecarPeer
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            payload = sized(MAX_FRAME_BYTES, a_send, encode_frame).payload
            with link.pause_reads() as readable:
                first = peer.task(bridge.send(a_send().target, payload))
                await readable.wait()
                entered = asyncio.Event()
                second = peer.task(_begin_wait(bridge, entered))
                await entered.wait()
                second.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await second

            sent = await link.request()
            receipt = a_sent(id=sent.id, correlation_id=sent.correlation_id)
            await link.reply(receipt)
            assert await first == receipt.receipt
            poll = peer.task(bridge.wait(0))
            request = await link.request()
            assert request == Wait(id=request.id, timeout=0)
            await link.reply(a_delivery(id=request.id, message=None))
            assert await poll is None

    @guard_process_test
    async def test_lost_connection_releases_a_blocked_send(
        self, peer: SidecarPeer
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            payload = sized(MAX_FRAME_BYTES, a_send, encode_frame).payload
            with link.pause_reads() as readable:
                send = peer.task(bridge.send(a_send().target, payload))
                await readable.wait()
                link.abort()
            with pytest.raises(SendUnconfirmed) as error:
                await send
            assert isinstance(error.value.reason, BridgeClosed)


async def _begin_wait(bridge: BridgeClient, entered: asyncio.Event) -> None:
    entered.set()
    await bridge.wait()


@guard_process_test
async def test_wrong_correlation_releases_all_dispatched_requests(
    peer: SidecarPeer,
) -> None:
    async with connect(peer.path) as bridge:
        link = await peer.connection()
        first = peer.task(bridge.send("worker", "first"))
        first_request = await link.request()
        second = peer.task(bridge.send("worker", "second"))
        second_request = await link.request()
        waiting = peer.task(bridge.wait())
        await link.request()

        await link.reply(
            a_sent(id=first_request.id, correlation_id=second_request.correlation_id)
        )
        with pytest.raises(SendUnconfirmed) as first_failure:
            await first
        with pytest.raises(SendUnconfirmed) as second_failure:
            await second
        with pytest.raises(BridgeProtocolError):
            await waiting
        assert first_failure.value.correlation_id == first_request.correlation_id
        assert second_failure.value.correlation_id == second_request.correlation_id
