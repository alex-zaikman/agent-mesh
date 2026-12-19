"""A lost state response cannot turn into a second write or interrupt sends."""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest
from jsonschema import Draft202012Validator
from mcp import Client

from agentmesh.bridge import Kind
from agentmesh.bridge.client import connect
from agentmesh.bridge.storage import StateClient, StateError
from agentmesh.contract.files import Result, StateReply, pack
from agentmesh.contract.storage import BLOCK_BYTES, Op, Status
from tests.toolkit.bridgepeer import SidecarPeer
from tests.toolkit.mcpprocess import launch_shim
from tests.toolkit.messages import KNOWN_ID, REPLY_OPTIONS, a_sent
from tests.toolkit.processes import guard_process_test
from tests.toolkit.storage import PausedSource, shim, state_reply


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
            trace_id=KNOWN_ID,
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
            trace_id=KNOWN_ID,
            operation_id=request.operation_id,
            op=Op.GET,
            result=Result(revision="1"),
        )
    )
    with pytest.raises(StateError, match=Status.UNKNOWN):
        await pending


@guard_process_test
async def test_state_schema_rejects_zero_trace_ids(peer: SidecarPeer) -> None:
    async with Client(shim(peer.path)) as client:
        tools = (await client.list_tools()).tools
        put = next(tool for tool in tools if tool.name == Op.PUT)
        schema = Draft202012Validator(put.output_schema)
        result = Result(revision="1").model_dump(mode="json")
        schema.validate({**result, "trace_id": KNOWN_ID.hex})
        assert not schema.is_valid({**result, "trace_id": "0" * 32})


@pytest.mark.parametrize("result", [Result(), Result(status=Status.IDLE)])
async def test_mcp_rejects_incomplete_write_receipt(
    peer: SidecarPeer, result: Result
) -> None:
    async with Client(shim(peer.path)) as client:
        pending = peer.task(
            client.call_tool(Op.PUT, {"bucket": "data", "key": "k", "data": ""})
        )
        link = await peer.connection()
        request = await link.request()
        receipt = state_reply(request, result)
        await link.reply(receipt)
        response = await pending
        assert response.is_error
        assert response.content[0].text == Status.UNKNOWN
        assert response.structured_content == {"trace_id": receipt.trace_id.hex}


@guard_process_test
async def test_stalled_state_output_retires_shim(peer: SidecarPeer) -> None:
    parameters = shim(peer.path)
    parameters.env = {"AGENTMESH_WIRE_IO_TIMEOUT": "1"}
    async with launch_shim(peer.path, parameters=parameters) as host:
        await host.initialize()
        with host.pause_stdout() as readable:
            await host.send(
                "tools/call",
                {"name": Op.OPEN, "arguments": {"bucket": "data", "key": "k"}},
                request_id=1,
            )
            link = await peer.connection()
            request = await link.request()
            result = Result(handle=uuid4(), revision="1", data=pack(b"x" * BLOCK_BYTES))
            await link.reply(state_reply(request, result))
            await readable.wait()
            assert await link.reader.read() == b""
            assert await host.process.wait() == 0


@guard_process_test
async def test_cancel_pending_watch_invalidates_only_that_handle(
    peer: SidecarPeer,
) -> None:
    async with launch_shim(peer.path, parameters=shim(peer.path)) as host:
        await host.initialize()
        await host.send(
            "tools/call",
            {"name": Op.OPEN, "arguments": {"bucket": "data", "key": "k"}},
            request_id=1,
        )
        link = await peer.connection()
        request = await link.request()
        handle = uuid4()
        await link.reply(
            state_reply(request, Result(handle=handle, status=Status.MISSING))
        )
        assert (await host.response())["id"] == 1
        poll = {"name": Op.NEXT, "arguments": {"handle": str(handle)}}
        await host.send("tools/call", poll, request_id=2)
        assert (await link.request()).op == Op.NEXT
        await host.send("tools/call", poll, request_id=3)
        assert (await host.response())["result"]["content"][0]["text"] == Status.FULL
        await host.send("notifications/cancelled", {"requestId": 2})
        assert await link.reader.read() == b""
        await host.send("tools/call", poll, request_id=4)
        assert (await host.response())["result"]["content"][0]["text"] == Status.DENIED


@guard_process_test
async def test_cancel_upload_waits_for_source_before_returning(
    peer: SidecarPeer,
) -> None:
    with PausedSource() as source:
        pending = peer.task(StateClient(peer.path).upload("files", source))
        await source.started.wait()
        pending.cancel()
        try:
            await asyncio.sleep(0)
            assert not pending.done()
        finally:
            source.resume.set()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert source.tell() == 0


async def test_closing_expired_watch_is_idempotent(peer: SidecarPeer) -> None:
    changes = StateClient(peer.path).watch("data", "key")
    initial = peer.task(anext(changes))
    link = await peer.connection()
    request = await link.request()
    await link.reply(
        state_reply(request, Result(handle=uuid4(), status=Status.MISSING))
    )
    assert await initial is None
    await link.close()
    await changes.aclose()


async def test_missing_socket_is_unavailable_before_dispatch(tmp_path: Path) -> None:
    path = tmp_path / "gone"
    async with Client(shim(path)) as client:
        response = await client.call_tool(
            Op.PUT, {"bucket": "data", "key": "k", "data": ""}
        )
        assert response.is_error
        assert response.content[0].text == Status.UNAVAILABLE
        assert response.structured_content is None
    with pytest.raises(StateError, match=Status.UNAVAILABLE):
        await StateClient(path).put("data", "k", b"")


@guard_process_test
async def test_closed_stdout_releases_watch_without_stdin_eof(
    peer: SidecarPeer,
) -> None:
    async with launch_shim(peer.path, parameters=shim(peer.path)) as host:
        await host.initialize()
        await host.send(
            "tools/call",
            {"name": Op.OPEN, "arguments": {"bucket": "data", "key": "k"}},
            request_id=1,
        )
        link = await peer.connection()
        request = await link.request()
        host.close_stdout()
        await asyncio.sleep(0)
        await link.reply(
            state_reply(request, Result(handle=uuid4(), status=Status.MISSING))
        )
        assert await link.reader.read() == b""
        assert await host.process.wait() == 0
