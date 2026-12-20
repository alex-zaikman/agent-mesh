"""Exercise the installed MCP shim against the SDK and real process pipes."""

from __future__ import annotations

import json

import pytest
from jsonschema import Draft202012Validator
from mcp import Client
from mcp.shared.exceptions import MCPError
from mcp.types import INVALID_PARAMS

from agentmesh.contract.conversation import Action, Kind
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES
from agentmesh.contract.presets import notification
from agentmesh.contract.protocol import (
    STORAGE_REFUSED,
    FailureCode,
    Reason,
    Refused,
    Send,
    Sent,
    StorageRefused,
    Wait,
)
from tests.toolkit.bridgepeer import SidecarPeer
from tests.toolkit.mcpprocess import launch_shim, shim_parameters
from tests.toolkit.messages import (
    KNOWN_ID,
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


class TestMCP:
    @guard_process_test
    async def test_stdio_client_can_discover_both_tools(
        self, peer: SidecarPeer
    ) -> None:
        async with launch_shim(peer.path) as host:
            await host.initialize()
            await host.send("tools/list", {}, request_id=1)
            tools = (await host.response())["result"]["tools"]
            assert {tool["name"] for tool in tools} == {SEND, WAIT}

    @guard_process_test
    async def test_concurrent_first_calls_share_one_sidecar_socket(
        self, peer: SidecarPeer
    ) -> None:
        async with Client(shim_parameters(peer.path)) as client:
            first = peer.task(client.call_tool(SEND, {**MCP_REPLY, "payload": "one"}))
            second = peer.task(client.call_tool(SEND, {**MCP_REPLY, "payload": "two"}))
            link = await peer.connection()
            requests = [await link.request(), await link.request()]
            replies = {request.payload: a_sent(id=request.id) for request in requests}
            assert len(peer.links) == 1
            await link.reply(replies["two"])
            await link.reply(replies["one"])
            assert (await first).structured_content == replies[
                "one"
            ].receipt.model_dump(mode="json")
            assert (await second).structured_content == replies[
                "two"
            ].receipt.model_dump(mode="json")

    @guard_process_test
    async def test_stdio_tools_advertise_and_return_the_same_shapes(
        self, peer: SidecarPeer
    ) -> None:
        async with Client(shim_parameters(peer.path)) as client:
            tools = (await client.list_tools()).tools
            assert [tool.name for tool in tools] == [SEND, WAIT]
            assert not peer.links

            send = peer.task(client.call_tool(SEND, {**MCP_REPLY, "payload": "draft"}))
            link = await peer.connection()
            request = await link.request()
            assert isinstance(request, Send)
            assert request == Send(
                **REPLY,
                id=request.id,
                payload="draft",
            )
            sent = a_sent(id=request.id)
            await link.reply(sent)
            result = await send
            assert result.structured_content == sent.receipt.model_dump(mode="json")
            assert json.loads(result.content[0].text) == result.structured_content
            receipts = Draft202012Validator(tools[0].output_schema)
            receipts.validate(result.structured_content)
            assert not receipts.is_valid(
                {**result.structured_content, "trace_id": "0" * 32}
            )

            wait = peer.task(client.call_tool(WAIT, {"timeout": 0}))
            request = await link.request()
            assert request == Wait(id=request.id, timeout=0)
            delivery = a_delivery(id=request.id, message=received(grant=notification()))
            await link.reply(delivery)
            result = await wait
            assert result.structured_content == {
                "message": delivery.message.model_dump(mode="json")
            }
            assert result.structured_content["message"][
                "grant"
            ] == notification().model_dump(mode="json")
            deliveries = Draft202012Validator(tools[1].output_schema)
            deliveries.validate(result.structured_content)
            invalid = {**result.structured_content["message"], "trace_id": "malformed"}
            assert not deliveries.is_valid({"message": invalid})

    @guard_process_test
    async def test_refusal_is_a_structured_tool_result_with_remaining_actions(
        self, peer: SidecarPeer
    ) -> None:
        async with Client(shim_parameters(peer.path)) as client:
            tools = (await client.list_tools()).tools
            call = peer.task(client.call_tool(SEND, {**MCP_REPLY, "payload": "draft"}))
            link = await peer.connection()
            request = await link.request()
            assert isinstance(request, Send)
            refusal = Refused(
                code=Reason.KIND,
                task_id=KNOWN_ID,
                conversation_id=request.conversation_id,
                trace_id=KNOWN_ID,
                operation_id=request.operation_id,
                actions=(Action(kind=Kind.ANSWER, target="agent.worker"),),
            )
            await link.reply(Sent(id=request.id, receipt=refusal))
            result = await call
            assert not result.is_error
            assert result.structured_content == refusal.model_dump(mode="json")
            Draft202012Validator(tools[0].output_schema).validate(
                result.structured_content
            )

    @guard_process_test
    async def test_invalid_and_unknown_calls_do_not_open_a_socket(
        self, peer: SidecarPeer
    ) -> None:
        async with Client(shim_parameters(peer.path)) as client:
            misdirected = await client.call_tool(
                SEND, {**MCP_REPLY, "payload": "draft", "target": "other"}
            )
            assert misdirected.is_error
            invalid = await client.call_tool(WAIT, {"timeout": "null", "id": "secret"})
            assert invalid.is_error
            assert invalid.content[0].text == (
                "Invalid tool arguments. timeout: Nonnegative seconds, zero to poll, or null to use the default. "
                "Remove arguments absent from the tool schema."
            )
            with pytest.raises(MCPError) as error:
                await client.call_tool("list_participants", {})
            assert error.value.code == INVALID_PARAMS
            assert not peer.links

    @pytest.mark.parametrize(
        ("code", "hint"),
        [
            (FailureCode.SEND_REFUSED, "Choose a permitted target."),
            (
                FailureCode.INVALID_REQUEST,
                "Check the tool arguments and message size before trying again.",
            ),
            (
                FailureCode.INTERNAL,
                "Check that the sidecar is healthy before trying again.",
            ),
        ],
    )
    @guard_process_test
    async def test_remote_failure_provides_safe_actionable_text(
        self, peer: SidecarPeer, code: FailureCode, hint: str
    ) -> None:
        async with Client(shim_parameters(peer.path)) as client:
            call = peer.task(
                client.call_tool(SEND, {**MCP_REPLY, "payload": "private"})
            )
            link = await peer.connection()
            request = await link.request()
            await link.reply(a_failure(id=request.id, code=code, detail="private"))
            result = await call
            assert result.is_error
            assert result.content[0].text == f"Sidecar request failed ({code}). {hint}"

    @guard_process_test
    async def test_storage_refusal_warns_that_delivery_may_have_occurred(
        self, peer: SidecarPeer
    ) -> None:
        async with Client(shim_parameters(peer.path)) as client:
            call = peer.task(client.call_tool(SEND, {**MCP_REPLY, "payload": "draft"}))
            link = await peer.connection()
            request = await link.request()
            await link.reply(
                StorageRefused(
                    trace_id=KNOWN_ID,
                    operation_id=KNOWN_ID,
                    id=request.id,
                    message_id=KNOWN_ID,
                )
            )
            result = await call
            assert result.is_error
            assert STORAGE_REFUSED in result.content[0].text

    @guard_process_test
    async def test_unacknowledged_send_warns_the_agent_before_it_retries(
        self, peer: SidecarPeer
    ) -> None:
        async with Client(shim_parameters(peer.path)) as client:
            call = peer.task(client.call_tool(SEND, {**MCP_REPLY, "payload": "draft"}))
            link = await peer.connection()
            await link.request()
            await link.close()
            result = await call
            assert result.is_error
            assert result.content[0].text == (
                "sidecar closed the connection. The send may already have been published. "
                "Recover with the same operation ID 01a258c6-89b3-7527-854f-558b3f537cf6."
            )

    @guard_process_test
    async def test_stdio_cancellation_closes_old_socket_and_allows_a_new_call(
        self, peer: SidecarPeer
    ) -> None:
        async with launch_shim(peer.path) as host:
            await host.initialize()
            await host.send("tools/call", {"name": WAIT, "arguments": {}}, request_id=1)
            old = await peer.connection()
            request = await old.request()
            assert isinstance(request, Wait)
            await host.send("notifications/cancelled", {"requestId": 1})
            assert await old.reader.read() == b""

            await host.send(
                "tools/call", {"name": WAIT, "arguments": {"timeout": 0}}, request_id=2
            )
            new = await peer.connection()
            request = await new.request()
            assert request == Wait(id=request.id, timeout=0)
            await new.reply(a_delivery(id=request.id, message=None))
            response = await host.response()
            assert response["id"] == 2
            assert json.loads(response["result"]["content"][0]["text"]) == {
                "message": None
            }

    @guard_process_test
    async def test_stdin_eof_closes_pending_wait_and_exits(
        self, peer: SidecarPeer
    ) -> None:
        async with launch_shim(peer.path) as host:
            await host.initialize()
            await host.send("tools/call", {"name": WAIT, "arguments": {}}, request_id=1)
            link = await peer.connection()
            assert isinstance(await link.request(), Wait)
            host.stdin.close()
            assert await link.reader.read() == b""
            assert await host.process.wait() == 0
            for line in (await host.stdout.read()).splitlines():
                assert json.loads(line)["jsonrpc"] == "2.0"

    @guard_process_test
    async def test_eof_releases_socket_and_process_with_blocked_stdout(
        self, peer: SidecarPeer
    ) -> None:
        async with launch_shim(peer.path) as host:
            await host.initialize()
            with host.pause_stdout() as readable:
                await host.send(
                    "tools/call", {"name": WAIT, "arguments": {}}, request_id=1
                )
                link = await peer.connection()
                request = await link.request()
                envelope = received(payload="x" * (MAX_ENVELOPE_BYTES // 2))
                await link.reply(a_delivery(id=request.id, message=envelope))
                await readable.wait()
                host.stdin.close()
                assert await link.reader.read() == b""
                assert await host.process.wait() == 0


@guard_process_test
async def test_json_escaped_payload_fits_decoded_bridge_frame(
    peer: SidecarPeer,
) -> None:
    payload = "é" * (MAX_ENVELOPE_BYTES // 2 - 1024)
    async with launch_shim(peer.path) as host:
        await host.initialize()
        await host.send(
            "tools/call",
            {"name": SEND, "arguments": {**MCP_REPLY, "payload": payload}},
            request_id=1,
        )
        link = await peer.connection()
        request = await link.request()
        assert isinstance(request, Send)
        assert request.payload == payload
        await link.reply(
            a_sent(
                id=request.id,
                trace_id=KNOWN_ID,
                operation_id=request.operation_id,
            )
        )
        assert (await host.response())["id"] == 1
