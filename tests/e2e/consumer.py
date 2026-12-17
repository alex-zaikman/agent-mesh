"""Scenarios requiring an installed customer adapter or optional extras."""

from __future__ import annotations

import io
from pathlib import Path

import pytest
from mcp import Client

from agentmesh.bridge.storage import StateError
from agentmesh.contract.storage import Status
from agentmesh.spawner import Mesh, SpawnContract, Team, open_mesh
from agentmesh.spawner.approvals import Approvals
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.meshes import Participant
from tests.toolkit.servers import pinned
from tests.toolkit.slack import SlackPeer
from tests.toolkit.storage import BUCKETS, client, shim


@pytest.mark.parametrize("role", ["approved", "unapproved"])
async def test_team_approval_visibility(mesh: Mesh, tmp_path: Path, role: str) -> None:
    sender = Participant()
    await sender.spawn(mesh, "sender", durable=False, can_talk_to=["agent"])
    async with SlackPeer().connect() as chat:
        relay = Approvals(chat, chat.owner, lambda task: 30)
        team = Team(mesh, approvals=relay if role == "approved" else None)
        await team.spawn(
            SpawnContract("agent", ["sender"]),
            display_name="Agent",
            purpose="Work",
            harness="acme",
            config=Harnesses(tmp_path).config(role),
        )
        await sender.send("agent", "go")
        assert await sender.next() == "go"


async def test_file_reference_does_not_grant_access() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        sender = await client(mesh, "sender")
        denied = await client(mesh, "denied", ())
        ref = await sender.upload("files", io.BytesIO(b"authorized"))
        async with Client(shim(denied.path, ())) as mcp:
            assert {tool.name for tool in (await mcp.list_tools()).tools} == {
                "send_message",
                "wait_for_message",
            }
        with pytest.raises(StateError, match=Status.DENIED):
            await denied.download(ref, io.BytesIO())
        out = io.BytesIO()
        await sender.download(ref, out)
        assert out.getvalue() == b"authorized"
