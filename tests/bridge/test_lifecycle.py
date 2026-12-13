"""Fail closed on socket and protocol faults, and release abandoned waits."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from enum import StrEnum

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from agentmesh.bridge import Kind
from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.bridge.errors import BridgeClosed, BridgeProtocolError, SendUnconfirmed
from agentmesh.contract.protocol import FRAME_END, MAX_FRAME_BYTES, encode_frame
from tests.toolkit.bridgepeer import SidecarLink, SidecarPeer, sidecar_peer
from tests.toolkit.messages import (
    REPLY_OPTIONS,
    a_delivery,
    a_sent,
    padded,
    received,
    wire_line,
)
from tests.toolkit.processes import guard_process_test


class Action(StrEnum):
    SEND = "send"
    CLOSE = "close"
    CANCEL_WAIT = "cancel wait"


class TestLifecycle:
    @given(st.lists(st.sampled_from(Action), min_size=1, max_size=8))
    @settings(max_examples=24, deadline=None)
    @guard_process_test
    async def test_command_sequences_follow_the_session_lifecycle(
        self, actions: list[Action]
    ) -> None:
        async with sidecar_peer() as peer, connect(peer.path) as bridge:
            link = await peer.connection()
            open_session = True
            for action in actions:
                await _exercise(peer, bridge, link, action, open_session)
                open_session = open_session and action is Action.SEND
                assert bridge.closed is not open_session

    @guard_process_test
    async def test_full_sized_reply_survives_immediate_eof(
        self, peer: SidecarPeer
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            wait = peer.task(bridge.wait())
            request = await link.request()
            delivery = a_delivery(
                id=request.id, message=received(payload="x" * (128 * 1024))
            )
            frame = padded(
                encode_frame(delivery).removesuffix(FRAME_END),
                MAX_FRAME_BYTES - len(FRAME_END),
            )
            await link.raw(frame + FRAME_END)
            await link.close()
            assert await wait == delivery.message
            with pytest.raises(BridgeClosed):
                await bridge.wait()

    @pytest.mark.parametrize(
        "frame",
        [
            pytest.param(lambda _: b"?" + FRAME_END, id="bad-json"),
            pytest.param(
                lambda request_id: (
                    padded(
                        encode_frame(a_delivery(id=request_id)).removesuffix(FRAME_END),
                        MAX_FRAME_BYTES,
                    )
                    + FRAME_END
                ),
                id="one-byte-over",
            ),
            pytest.param(
                lambda _: b"x" * (MAX_FRAME_BYTES + 1) + FRAME_END, id="stream-overrun"
            ),
            pytest.param(
                lambda request_id: encode_frame(a_sent(id=request_id)), id="wrong-kind"
            ),
            pytest.param(
                lambda request_id: encode_frame(a_delivery(id=request_id + 1)),
                id="wrong-id",
            ),
        ],
    )
    @guard_process_test
    async def test_faulty_reply_retires_the_socket(
        self, peer: SidecarPeer, frame: Callable[[int], bytes]
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            wait = peer.task(bridge.wait())
            request = await link.request()
            await link.raw(frame(request.id))
            with pytest.raises(BridgeProtocolError):
                await wait
            assert await link.reader.read() == b""

    @guard_process_test
    async def test_eof_mid_frame_is_a_protocol_error(self, peer: SidecarPeer) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            wait = peer.task(bridge.wait())
            await link.request()
            await link.raw(b'{"type":')
            await link.close()
            with pytest.raises(BridgeProtocolError, match="mid-frame"):
                await wait

    @guard_process_test
    async def test_close_joins_concurrent_callers_and_unblocks_wait(
        self, peer: SidecarPeer
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            wait = peer.task(bridge.wait())
            await link.request()
            await asyncio.gather(bridge.close(), bridge.close())
            with pytest.raises(BridgeClosed):
                await wait
            assert await link.reader.read() == b""

    @guard_process_test
    async def test_cancelling_dispatched_wait_closes_socket_and_other_calls(
        self, peer: SidecarPeer
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            wait = peer.task(bridge.wait())
            await link.request()
            sent = peer.task(bridge.reply(Kind.RESULT, "draft", **REPLY_OPTIONS))
            await link.request()
            wait.cancel()
            with pytest.raises(asyncio.CancelledError):
                await wait
            with pytest.raises(SendUnconfirmed) as error:
                await sent
            assert isinstance(error.value.reason, BridgeClosed)
            assert await link.reader.read() == b""

    @guard_process_test
    async def test_duplicate_reply_on_an_idle_socket_leaves_a_diagnostic(
        self, peer: SidecarPeer, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            sent = peer.task(bridge.reply(Kind.RESULT, "draft", **REPLY_OPTIONS))
            request = await link.request()
            receipt = a_sent(id=request.id, correlation_id=request.correlation_id)
            await link.reply(receipt)
            assert await sent == receipt.receipt
            await link.reply(receipt)
            assert await link.reader.read() == b""
            assert caplog.record_tuples == [
                (
                    "agentmesh.bridge.client",
                    logging.WARNING,
                    "Sidecar connection retired: sidecar replied to an unknown request",
                )
            ]

    @guard_process_test
    async def test_nested_unknown_fields_are_rejected_by_default(
        self, peer: SidecarPeer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("AGENTMESH_WIRE_UNKNOWN_FIELDS", raising=False)
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            wait = peer.task(bridge.wait())
            request = await link.request()
            message = a_delivery(id=request.id)
            supplied = received().model_dump(mode="json") | {"future": 1}
            await link.raw(wire_line(message, message=supplied) + FRAME_END)
            with pytest.raises(BridgeProtocolError):
                await wait

    @guard_process_test
    async def test_ignore_policy_is_loaded_once_and_applies_to_nested_envelope(
        self, peer: SidecarPeer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AGENTMESH_WIRE_UNKNOWN_FIELDS", "ignore")
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            monkeypatch.setenv("AGENTMESH_WIRE_UNKNOWN_FIELDS", "reject")
            wait = peer.task(bridge.wait())
            request = await link.request()
            message = received()
            supplied = message.model_dump(mode="json") | {"future": 1}
            await link.raw(
                wire_line(a_delivery(id=request.id), message=supplied) + FRAME_END
            )
            assert await wait == message


async def _exercise(
    peer: SidecarPeer,
    bridge: BridgeClient,
    link: SidecarLink,
    action: Action,
    open_session: bool,
) -> None:
    if action is Action.CLOSE:
        await bridge.close()
    elif not open_session:
        with pytest.raises(BridgeClosed):
            if action is Action.SEND:
                await bridge.reply(Kind.RESULT, "draft", **REPLY_OPTIONS)
            else:
                await bridge.wait()
    elif action is Action.SEND:
        sent = peer.task(bridge.reply(Kind.RESULT, "draft", **REPLY_OPTIONS))
        request = await link.request()
        reply = a_sent(id=request.id, correlation_id=request.correlation_id)
        await link.reply(reply)
        assert await sent == reply.receipt
    else:
        wait = peer.task(bridge.wait())
        await link.request()
        wait.cancel()
        with pytest.raises(asyncio.CancelledError):
            await wait
        assert await link.reader.read() == b""
