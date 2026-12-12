"""Complete a two-agent handoff through installed MCP processes and Unix peers."""

from __future__ import annotations

from mcp import Client

from agentmesh.contract.protocol import Send, Wait
from tests.toolkit.bridgepeer import sidecar_peer
from tests.toolkit.mcpprocess import shim_parameters
from tests.toolkit.messages import a_delivery, a_failure, a_sent, an_envelope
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
                    author.call_tool(SEND, {"target": "reviewer", "payload": draft})
                )
                author_link = await author_peer.connection()
                request = await author_link.request()
                assert isinstance(request, Send)
                assert request == Send(
                    id=request.id,
                    correlation_id=request.correlation_id,
                    target="reviewer",
                    payload=draft,
                )
                receipt = a_sent(id=request.id, correlation_id=request.correlation_id)
                await author_link.reply(receipt)
                incoming = an_envelope(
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
                    reviewer.call_tool(SEND, {"target": "outsider", "payload": "draft"})
                )
                request = await reviewer_link.request()
                assert isinstance(request, Send)
                assert request == Send(
                    id=request.id,
                    correlation_id=request.correlation_id,
                    target="outsider",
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
                        SEND, {"target": "reviewer", "payload": "checking in"}
                    )
                )
                request = await author_link.request()
                assert isinstance(request, Send)
                assert request == Send(
                    id=request.id,
                    correlation_id=request.correlation_id,
                    target="reviewer",
                    payload="checking in",
                )
                await author_link.close()
                uncertain = await follow_up
                assert uncertain.is_error
                assert uncertain.structured_content == {
                    "correlation_id": str(request.correlation_id)
                }
                assert (
                    "Confirm whether the recipient received it before retrying."
                    in uncertain.content[0].text
                )

                author_wait = author_peer.task(author.call_tool(WAIT, {"timeout": 5}))
                author_reconnect = await author_peer.connection()
                waiting = await author_reconnect.request()
                assert waiting == Wait(id=waiting.id, timeout=5)
                answer = "Review complete. The example is correct."
                final_send = reviewer_peer.task(
                    reviewer.call_tool(
                        SEND,
                        {
                            "target": "author",
                            "payload": answer,
                            "done": True,
                            "correlation_id": str(incoming.correlation_id),
                        },
                    )
                )
                request = await reviewer_link.request()
                assert isinstance(request, Send)
                assert request == Send(
                    id=request.id,
                    correlation_id=incoming.correlation_id,
                    target="author",
                    payload=answer,
                    done=True,
                )
                receipt = a_sent(id=request.id, correlation_id=request.correlation_id)
                await reviewer_link.reply(receipt)
                done = an_envelope(
                    id=receipt.receipt.message_id,
                    correlation_id=receipt.receipt.correlation_id,
                    sender="reviewer",
                    target="agent.author",
                    payload=request.payload,
                    done=request.done,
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
