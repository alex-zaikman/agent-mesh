"""An explicit reference carries only its own delivery's known trace."""

from uuid import uuid7

import pytest

from agentmesh.bridge import Kind, MessageRef
from agentmesh.bridge.client import connect
from agentmesh.bridge.errors import BridgeProtocolError, SendUnconfirmed
from agentmesh.contract.protocol import Send
from agentmesh.logs.context import bind_trace, message_context
from tests.toolkit.bridgepeer import SidecarPeer
from tests.toolkit.messages import a_sent, received
from tests.toolkit.processes import guard_process_test


@guard_process_test
async def test_exact_reference_rejects_a_crossed_receipt(peer: SidecarPeer) -> None:
    message = received()
    ref = MessageRef(message_id=message.id, conversation_id=message.conversation_id)
    async with connect(peer.path) as bridge:
        link = await peer.connection()
        with message_context(message):
            sent = peer.task(bridge.reply(Kind.RESULT, "done", parent=ref))
        request = await link.request()
        assert isinstance(request, Send)
        await link.reply(
            a_sent(id=request.id, operation_id=request.operation_id, trace_id=uuid7())
        )
        with pytest.raises(SendUnconfirmed) as error:
            await sent
        assert isinstance(error.value.reason, BridgeProtocolError)
        assert error.value.trace_id == message.trace_id


@guard_process_test
async def test_lost_reply_uses_delivery_trace_only_for_exact_reference(
    peer: SidecarPeer,
) -> None:
    message = received()
    exact = MessageRef(message_id=message.id, conversation_id=message.conversation_id)
    other_branch = MessageRef(message_id=message.id, conversation_id=uuid7())
    other_message = MessageRef(
        message_id=uuid7(), conversation_id=message.conversation_id
    )
    async with connect(peer.path) as bridge:
        link = await peer.connection()
        with message_context(message), bind_trace(uuid7()):
            pending = [
                peer.task(bridge.delegate("worker", "request", parent=ref))
                for ref in (exact, other_branch, other_message)
            ]
        for _ in pending:
            await link.request()
        await link.close()
        for call, expected in zip(pending, (message.trace_id, None, None), strict=True):
            with pytest.raises(SendUnconfirmed) as error:
                await call
            assert error.value.trace_id == expected
