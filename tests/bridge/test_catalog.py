"""Each opt-in action must be absent from dispatch when hidden."""

from __future__ import annotations

from itertools import combinations
from pathlib import Path

import pytest
from mcp.shared.exceptions import MCPError
from mcp.types import CallToolRequestParams

from agentmesh.bridge.mcp import Shim
from agentmesh.contract.team import Action, Participant, TeamView
from agentmesh.settings.wire import WireSettings


@pytest.mark.parametrize(
    "actions",
    [
        frozenset(group)
        for n in range(len(Action) + 1)
        for group in combinations(Action, n)
    ],
)
async def test_catalog(tmp_path: Path, actions: frozenset[Action]) -> None:
    path = tmp_path / "view"
    shim = Shim(tmp_path / "absent", WireSettings(), path, True, actions)
    catalog = await shim.list_tools(None, None)
    assert {s.name for s in catalog.tools} == {
        "send_message",
        "list_participants",
        "list_destinations",
        *actions,
    }
    for hidden in {"wait_for_message", *Action} - actions:
        with pytest.raises(MCPError):
            await shim.call_tool(None, CallToolRequestParams(name=hidden, arguments={}))


async def test_discovery_rereads_without_socket(tmp_path: Path) -> None:
    path = tmp_path / "view"
    shim = Shim(tmp_path / "absent", WireSettings(), path, True)
    params = CallToolRequestParams(name="list_participants", arguments={})
    me = Participant(name="me", display_name="Me", purpose="Review")
    peer = Participant(name="you", display_name="You", purpose="Build")
    for peers in ((), (peer,), ()):
        path.write_text(
            TeamView(caller=me, participants=peers, destinations=()).model_dump_json()
        )
        assert (await shim.call_tool(None, params)).structured_content == {
            "caller": me.model_dump(),
            "participants": [p.model_dump() for p in peers],
        }
    path.write_text("{")
    assert (await shim.call_tool(None, params)).is_error
