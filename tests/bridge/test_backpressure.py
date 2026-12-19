"""Cancel queued writes and recover from a peer lost under backpressure."""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
from uuid import uuid7

import pytest

from agentmesh.bridge import Kind
from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.bridge.client import logger as bridge_log
from agentmesh.bridge.errors import BridgeClosed, BridgeProtocolError, SendUnconfirmed
from agentmesh.contract.protocol import MAX_FRAME_BYTES, Wait, encode_frame
from agentmesh.logs.context import ContextFilter, bind_trace, log_identity
from agentmesh.settings.wire import WireSettings
from tests.toolkit.bridgepeer import SidecarPeer
from tests.toolkit.clock import loop_clock
from tests.toolkit.messages import (
    KNOWN_ID,
    REPLY_OPTIONS,
    a_delivery,
    a_send,
    a_sent,
    received,
    sized,
)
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
                first = peer.task(bridge.reply(Kind.RESULT, payload, **REPLY_OPTIONS))
                await readable.wait()
                entered = asyncio.Event()
                second = peer.task(_begin_wait(bridge, entered))
                await entered.wait()
                second.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await second

            sent = await link.request()
            receipt = a_sent(id=sent.id)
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
                send = peer.task(bridge.reply(Kind.RESULT, payload, **REPLY_OPTIONS))
                await readable.wait()
                link.abort()
            with pytest.raises(SendUnconfirmed) as error:
                await send
            assert isinstance(error.value.reason, BridgeClosed)

    @guard_process_test
    async def test_silent_peer_retires_the_socket_after_dispatch(
        self, peer: SidecarPeer
    ) -> None:
        request = a_send()
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            with loop_clock() as clock, bind_trace(uuid7()):
                sending = peer.task(
                    bridge.reply(Kind.RESULT, request.payload, **REPLY_OPTIONS)
                )
                dispatched = await link.request()
                assert dispatched == request.model_copy(update={"id": dispatched.id})
                clock.advance(WireSettings().io_timeout)

                with pytest.raises(SendUnconfirmed) as error:
                    await sending

            assert error.value.trace_id is None
            assert isinstance(error.value.reason, BridgeClosed)
            assert await link.reader.read() == b""


async def _begin_wait(bridge: BridgeClient, entered: asyncio.Event) -> None:
    entered.set()
    await bridge.wait()


@guard_process_test
async def test_wrong_trace_releases_all_dispatched_requests(
    peer: SidecarPeer, caplog: pytest.LogCaptureFixture, request: pytest.FixtureRequest
) -> None:
    context_filter = ContextFilter()
    caplog.handler.addFilter(context_filter)
    request.addfinalizer(lambda: caplog.handler.removeFilter(context_filter))
    async with AsyncExitStack() as stack:
        with (
            bind_trace(uuid7(), message_id=uuid7()),
            log_identity(
                agent_name="requester",
                trace_id=str(uuid7()),
                message_id=str(uuid7()),
            ),
        ):
            bridge = await stack.enter_async_context(connect(peer.path))
        link = await peer.connection()
        parent = received(trace_id=uuid7())
        first = peer.task(
            bridge.reply(Kind.RESULT, "first", parent=parent, operation_id=KNOWN_ID)
        )
        first_request = await link.request()
        second = peer.task(bridge.reply(Kind.RESULT, "second", **REPLY_OPTIONS))
        await link.request()
        waiting = peer.task(bridge.wait())
        await link.request()

        await link.reply(a_sent(id=first_request.id))
        with pytest.raises(SendUnconfirmed) as first_failure:
            await first
        with pytest.raises(SendUnconfirmed) as second_failure:
            await second
        with pytest.raises(BridgeProtocolError):
            await waiting
        assert first_failure.value.trace_id == parent.trace_id
        assert second_failure.value.trace_id is None
        (record,) = [entry for entry in caplog.records if entry.name == bridge_log.name]
        assert record.agent_name == "requester"
        assert "trace_id" not in vars(record)
        assert "message_id" not in vars(record)
