"""A lost state response cannot turn into a second write or interrupt sends."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.bridge import Kind
from agentmesh.bridge.client import connect
from agentmesh.bridge.storage import StateClient, StateError
from agentmesh.contract.files import Result, StateReply
from agentmesh.contract.storage import Op, Status
from tests.toolkit.bridgepeer import SidecarPeer
from tests.toolkit.messages import REPLY_OPTIONS, a_sent


async def test_lost_write_is_unknown(peer: SidecarPeer) -> None:
    state = StateClient(peer.path)
    pending = peer.task(state.put("data", "job", b"once"))
    link = await peer.connection()
    request = await link.request()
    assert request.op == Op.PUT
    link.abort()
    with pytest.raises(StateError, match=Status.UNKNOWN):
        await pending


async def test_cancel_write_leaves_message_socket_usable(peer: SidecarPeer) -> None:
    async with connect(peer.path) as client:
        messaging = await peer.connection()
        sent = peer.task(client.reply(Kind.RESULT, '"done"', **REPLY_OPTIONS))
        send = await messaging.request()
        pending = peer.task(StateClient(peer.path).put("data", "job", b"once"))
        state = await peer.connection()
        await state.request()
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert await state.reader.read() == b""
        response = a_sent(
            id=send.id,
            correlation_id=send.correlation_id,
            operation_id=send.operation_id,
        )
        await messaging.reply(response)
        assert await sent == response.receipt


async def test_wrong_operation_receipt_is_unknown(peer: SidecarPeer) -> None:
    pending = peer.task(StateClient(peer.path).put("data", "job", b"once"))
    link = await peer.connection()
    request = await link.request()
    await link.reply(
        StateReply(
            id=request.id,
            correlation_id=request.correlation_id,
            operation_id=request.operation_id,
            op=Op.GET,
            result=Result(revision="1"),
        )
    )
    with pytest.raises(StateError, match=Status.UNKNOWN):
        await pending
