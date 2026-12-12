"""Complete a two-agent handoff through installed MCP processes and Unix peers."""

from __future__ import annotations

from uuid import uuid7

from mcp import Client

from agentmesh.bridge.mcp import call_tool, receive_message
from agentmesh.contract.protocol import Send, Wait
from agentmesh.contract.trace import CORRELATION_ENV
from agentmesh.logs.context import correlation, current_correlation_id
from tests.toolkit.bridgepeer import sidecar_peer
from tests.toolkit.mcpprocess import shim_parameters
from tests.toolkit.messages import (
    MCP_REPLY,
    REPLY,
    a_delivery,
    a_failure,
    a_sent,
    received,
)
from tests.toolkit.processes import guard_process_test

SEND = "send_message"
WAIT = "wait_for_message"


class TestTeamHandoff:
    @guard_process_test
    async def test_two_shims_finish_handoff_after_refusal_and_lost_acknowledgement(
        self,
    ) -> None:
        async with sidecar_peer() as author_peer, sidecar_peer() as reviewer_peer:
            async with (
                Client(shim_parameters(author_peer.path)) as author,
                Client(shim_parameters(reviewer_peer.path)) as reviewer,
            ):
                assert [tool.name for tool in (await author.list_tools()).tools] == [
                    SEND,
                    WAIT,
                ]
                assert [tool.name for tool in (await reviewer.list_tools()).tools] == [
                    SEND,
                    WAIT,
                ]

                review_wait = reviewer_peer.task(reviewer.call_tool(WAIT, {}))
                reviewer_link = await reviewer_peer.connection()
                waiting = await reviewer_link.request()
                assert waiting == Wait(id=waiting.id, timeout=30)
                draft = "Draft ready\nReview the Unicode example: 雪"
                handoff = author_peer.task(
                    author.call_tool(SEND, {**MCP_REPLY, "payload": draft})
                )
                author_link = await author_peer.connection()
                request = await author_link.request()
                assert isinstance(request, Send)
                assert request == Send(
                    **REPLY,
                    id=request.id,
                    correlation_id=request.correlation_id,
                    payload=draft,
                )
                receipt = a_sent(id=request.id, correlation_id=request.correlation_id)
                await author_link.reply(receipt)
                incoming = received(
                    id=receipt.receipt.message_id,
                    correlation_id=receipt.receipt.correlation_id,
                    sender="author",
                    target="agent.reviewer",
                    payload=request.payload,
                )
                await reviewer_link.reply(a_delivery(id=waiting.id, message=incoming))
                assert (await handoff).structured_content == receipt.receipt.model_dump(
                    mode="json"
                )
                assert (await review_wait).structured_content == {
                    "message": incoming.model_dump(mode="json")
                }

                refused = reviewer_peer.task(
                    reviewer.call_tool(SEND, {**MCP_REPLY, "payload": "draft"})
                )
                request = await reviewer_link.request()
                assert isinstance(request, Send)
                assert request == Send(
                    **REPLY,
                    id=request.id,
                    correlation_id=request.correlation_id,
                    payload="draft",
                )
                await reviewer_link.reply(a_failure(id=request.id))
                refused_result = await refused
                assert refused_result.is_error
                assert refused_result.structured_content == {
                    "correlation_id": str(request.correlation_id)
                }

                follow_up = author_peer.task(
                    author.call_tool(
                        SEND,
                        {**MCP_REPLY, "payload": "checking in"},
                    )
                )
                request = await author_link.request()
                assert isinstance(request, Send)
                assert request == Send(
                    **REPLY,
                    id=request.id,
                    correlation_id=request.correlation_id,
                    payload="checking in",
                )
                await author_link.close()
                uncertain = await follow_up
                assert uncertain.is_error
                assert uncertain.structured_content == {
                    "correlation_id": str(request.correlation_id)
                }
                assert (
                    "Recover with the same operation ID 01a258c6-89b3-7527-854f-558b3f537cf6."
                    in uncertain.content[0].text
                )

                author_wait = author_peer.task(author.call_tool(WAIT, {"timeout": 5}))
                author_reconnect = await author_peer.connection()
                waiting = await author_reconnect.request()
                assert waiting == Wait(id=waiting.id, timeout=5)
                answer = "Review complete. The example is correct."
                with correlation(incoming.correlation_id):
                    final_send = reviewer_peer.task(
                        call_tool(
                            reviewer,
                            SEND,
                            {**MCP_REPLY, "payload": answer},
                        )
                    )
                request = await reviewer_link.request()
                assert isinstance(request, Send)
                assert request == Send(
                    **REPLY,
                    id=request.id,
                    correlation_id=incoming.correlation_id,
                    payload=answer,
                )
                receipt = a_sent(id=request.id, correlation_id=request.correlation_id)
                await reviewer_link.reply(receipt)
                done = received(
                    id=receipt.receipt.message_id,
                    correlation_id=receipt.receipt.correlation_id,
                    sender="reviewer",
                    target="agent.author",
                    payload=request.payload,
                    done=True,
                )
                await author_reconnect.reply(a_delivery(id=waiting.id, message=done))
                assert (
                    await final_send
                ).structured_content == receipt.receipt.model_dump(mode="json")
                assert (await author_wait).structured_content == {
                    "message": done.model_dump(mode="json")
                }

            assert await author_reconnect.reader.read() == b""
            assert await reviewer_link.reader.read() == b""


@guard_process_test
async def test_mcp_host_scopes_tool_calls_to_the_active_delivery() -> None:
    async with sidecar_peer() as peer, Client(shim_parameters(peer.path)) as client:
        tools = {tool.name: tool for tool in (await client.list_tools()).tools}
        assert "correlation_id" not in tools[SEND].input_schema["properties"]
        incoming = received(id=uuid7(), conversation_id=uuid7())

        async def reply() -> None:
            async with receive_message(client) as message:
                assert message == incoming
                incomplete = await call_tool(
                    client,
                    SEND,
                    {
                        "action": "result",
                        "payload": "partial",
                        "in_reply_to": str(incoming.id),
                    },
                )
                assert incomplete.is_error
                result = await call_tool(
                    client,
                    SEND,
                    {"action": "result", "payload": "received"},
                )
                assert not result.is_error
            assert current_correlation_id() is None

        processing = peer.task(reply())
        link = await peer.connection()
        wait = await link.request()
        await link.reply(a_delivery(id=wait.id, message=incoming))
        sent = await link.request()
        assert isinstance(sent, Send)
        assert (sent.correlation_id, sent.conversation_id, sent.in_reply_to) == (
            incoming.correlation_id,
            incoming.conversation_id,
            incoming.id,
        )
        await link.reply(
            a_sent(
                id=sent.id,
                correlation_id=sent.correlation_id,
                operation_id=sent.operation_id,
            )
        )
        await processing

        unscoped = await call_tool(
            client, SEND, {"action": "result", "payload": "unscoped"}
        )
        assert unscoped.is_error
        independent = peer.task(
            call_tool(
                client,
                SEND,
                {**MCP_REPLY, "payload": "new request"},
            )
        )
        new_send = await link.request()
        assert isinstance(new_send, Send)
        assert new_send.correlation_id != incoming.correlation_id
        await link.reply(a_sent(id=new_send.id, correlation_id=new_send.correlation_id))
        assert not (await independent).is_error


@guard_process_test
async def test_stdio_shim_inherits_managed_child_scope() -> None:
    identifier = uuid7()
    async with (
        sidecar_peer() as peer,
        Client(
            shim_parameters(peer.path, env={CORRELATION_ENV: str(identifier)})
        ) as client,
    ):
        sending = peer.task(client.call_tool(SEND, {**MCP_REPLY, "payload": "reply"}))
        link = await peer.connection()
        sent = await link.request()
        assert isinstance(sent, Send)
        assert sent.correlation_id == identifier
        await link.reply(a_sent(id=sent.id, correlation_id=identifier))
        assert not (await sending).is_error
