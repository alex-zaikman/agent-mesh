"""A scripted CLI per turn over the installed MCP shim and real NATS."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentmesh.spawner import (
    Action,
    HarnessProfile,
    ManagementPolicy,
    Mesh,
    SpawnContract,
    Team,
    presets,
)
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.meshes import Participant
from tests.toolkit.restart import exchange


async def test_recursive_team(mesh: Mesh, tmp_path: Path) -> None:
    clients = Harnesses(tmp_path)
    profiles = {
        alias: HarnessProfile(
            harness=harness,
            configure=clients.config,
            accepts=lambda options: options.model is None,
        )
        for alias, harness in (("review", "claude"), ("check", "cursor"))
    }
    team = Team(mesh, profiles=profiles, capacity=3)
    leaf = ManagementPolicy(
        actions=frozenset(Action),
        profiles=frozenset({"check"}),
        max_depth=2,
        future=frozenset({"checker"}),
    )
    policy = ManagementPolicy(
        actions=frozenset(Action),
        profiles=frozenset(profiles),
        max_depth=2,
        child=leaf,
        future=leaf.future,
    )
    owner = Participant()
    await owner.spawn(mesh, "owner", durable=False, can_talk_to=["manager"])
    manager = await team.spawn(
        SpawnContract("manager", ["owner", "reviewer"]),
        display_name="Manager",
        purpose="Coordinate",
        harness="codex",
        config=clients.config("manager"),
        can_manage_agents=policy,
    )
    receipt = await owner.send(
        "manager", "雪", delegates={"manager": presets.request_reply()}
    )
    async with asyncio.timeout(20):
        assert await owner.turns.get() == "checked 雪"
    assert (await owner.messages.get()).in_reply_to == receipt.message_id
    assert team.view_for(manager).participants == ()
    await team.release_children(receipt.task_id)


async def test_roster_replacement_preserves_prior_on_invalid_options(
    mesh: Mesh, tmp_path: Path
) -> None:
    clients = Harnesses(tmp_path)
    team = Team(mesh)
    manager = await team.spawn(
        SpawnContract("manager", ["worker"]),
        display_name="Manager",
        purpose="Coordinate",
        harness="claude",
        config=clients.config("manager"),
    )
    worker = await team.spawn(
        SpawnContract("worker"),
        display_name="Worker",
        purpose="Work",
        harness="cursor",
        config=clients.config("worker"),
    )
    with pytest.raises(ValueError):
        await team.replace(
            worker,
            SpawnContract("worker"),
            display_name="New",
            purpose="Work",
            harness="codex",
            options={"model": "--bad"},
            config=clients.config("new"),
        )
    assert [p.display_name for p in team.view_for(manager).participants] == ["Worker"]
    successor = await team.replace(
        worker,
        SpawnContract("worker"),
        display_name="New",
        purpose="Work",
        harness="codex",
        config=clients.config("new"),
    )
    await worker.stop()
    assert [p.display_name for p in team.view_for(manager).participants] == ["New"]
    await successor.stop()
    assert team.view_for(manager).participants == ()


async def test_durable_disk_only_restart(tmp_path: Path) -> None:
    turns = await exchange(tmp_path)
    assert [(delivery["kind"], payload) for delivery, payload in turns] == [
        ("request", "first"),
        ("question", "suffix?"),
        ("answer", "雪"),
        ("result", "first雪"),
    ]
    assert len({delivery["task_id"] for delivery, _ in turns}) == 1
    assert len({delivery["conversation_id"] for delivery, _ in turns}) == 1
    ids = [delivery["message_id"] for delivery, _ in turns]
    assert len(set(ids)) == 4
    assert [delivery["in_reply_to"] for delivery, _ in turns] == [None, *ids[:-1]]
