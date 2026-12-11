"""Reject MCP excess calls before I/O and admit calls again when capacity returns."""

from __future__ import annotations

import asyncio
from typing import cast

import pytest
from mcp.server import ServerRequestContext
from mcp.types import CallToolRequestParams

from agentmesh.bridge.mcp import CALLS_PER_SECOND, Shim
from agentmesh.settings.wire import WireSettings
from tests.toolkit.bridgepeer import SidecarPeer
from tests.toolkit.messages import a_delivery
from tests.toolkit.processes import guard_process_test


class TestRateLimit:
    @guard_process_test
    async def test_capacity_replenishes_without_dispatching_rejected_calls(
        self, peer: SidecarPeer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        loop = asyncio.get_running_loop()
        now = loop.time()
        monkeypatch.setattr(loop, "time", lambda: now)
        shim = Shim(peer.path, WireSettings())
        # The dispatcher does not use the SDK context for local tool calls.
        context = cast(ServerRequestContext[None], None)
        invalid = CallToolRequestParams(
            name="wait_for_message", arguments={"timeout": "0"}
        )
        valid = CallToolRequestParams(name="wait_for_message", arguments={"timeout": 0})

        try:
            for _ in range(CALLS_PER_SECOND):
                result = await shim.call_tool(context, invalid)
                assert result.is_error and result.content[0].text.startswith(
                    "Invalid tool arguments."
                )
            limited = await shim.call_tool(context, valid)
            assert (
                limited.is_error
                and limited.content[0].text
                == "Tool call rate limit reached. Wait briefly before trying again."
            )
            assert not peer.links

            now += 1
            called = peer.task(shim.call_tool(context, valid))
            link = await peer.connection()
            request = await link.request()
            await link.reply(a_delivery(id=request.id, message=None))
            assert (await called).structured_content == {"message": None}
        finally:
            await shim.close()
