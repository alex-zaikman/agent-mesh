"""Exercise raw management frames over the assigned sidecar socket."""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest

from agentmesh.bridge import Kind
from agentmesh.bridge.client import connect
from agentmesh.contract.team import ListAgents, ReplaceAgent, SpawnAgent, StopAgent
from agentmesh.spawner import (
    Action,
    HarnessProfile,
    LifecycleError,
    ManagementPolicy,
    Mesh,
    SpawnContract,
    Team,
    open_mesh,
    presets,
)
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import guard_process_test
from tests.toolkit.servers import pinned


@guard_process_test
async def test_wake_identity_lifetime_and_scoping(tmp_path: Path) -> None:
    release = asyncio.Queue()

    async def hold(_: str) -> None:
        await release.get()

    clients = Harnesses(tmp_path)
    manager = Participant(hold)
    worker = Participant()
    owner = Participant()
    profile = HarnessProfile(
        harness="cursor", configure=clients.config, accepts=lambda c: c.model is None
    )
    policy = ManagementPolicy(
        actions=frozenset(Action) - {Action.STOP},
        profiles=frozenset({"review"}),
        persistent=True,
        child=ManagementPolicy(
            actions=frozenset({Action.SPAWN}),
            profiles=frozenset({"review"}),
            max_depth=2,
        ),
        max_depth=2,
    )
    async with open_mesh(
        pinned(),
        runtime_builder=lambda spec: (
            manager.start if spec.contract.name == "manager" else worker.start
        ),
    ) as mesh:
        team = Team(mesh, profiles={"review": profile}, capacity=3)
        await owner.spawn(
            mesh, "owner", durable=False, can_talk_to=["manager", "temp", "saved"]
        )
        root = await team.spawn(
            SpawnContract("manager", ["temp", "saved", "owner"]),
            display_name="Manager",
            purpose="Manage",
            config=clients.config("manager"),
            harness="codex",
            can_manage_agents=policy,
        )
        receipt = await owner.send(
            "manager", "first", delegates={"manager": presets.request_reply()}
        )
        wake = await manager.messages.get()
        ref = {
            "in_reply_to": wake.message_id,
            "conversation_id": wake.conversation_id,
            "delivery_attempt": wake.delivery_attempt,
        }
        assert (
            await manager.client.manage(Action.LIST, ListAgents(**ref))
        ).result == "denied"
        async with connect(manager.path) as client:
            assert (
                await client.manage(
                    Action.LIST, ListAgents(**(ref | {"delivery_attempt": 2}))
                )
            ).result == "denied"
            args = SpawnAgent(
                **ref,
                name="temp",
                role="help",
                purpose="tasks",
                harness="review",
                operation_id=uuid4(),
            )
            invalid = args.model_copy(
                update={"options": {"model": "blocked"}, "operation_id": uuid4()}
            )
            assert (await client.manage(Action.SPAWN, invalid)).result == "denied"
            temp = await client.manage(Action.SPAWN, args)
            assert temp.result == "ok"
            saved = await client.manage(
                Action.SPAWN,
                args.model_copy(
                    update={
                        "operation_id": uuid4(),
                        "name": "saved",
                        "lifetime": "persistent",
                    }
                ),
            )
            assert saved.result == "ok"
            assert (
                await client.manage(
                    Action.STOP,
                    StopAgent(**ref, launch_id=saved.launch_id, operation_id=uuid4()),
                )
            ).result == "denied"
            await manager.reply(wake, Kind.QUESTION, "ready?")
            question = await owner.messages.get()
            release.put_nowait(None)
            await owner.send("manager", "second")
            second = await manager.messages.get()
            ref = {
                "in_reply_to": second.message_id,
                "conversation_id": second.conversation_id,
                "delivery_attempt": second.delivery_attempt,
            }
            assert (
                await client.manage(Action.LIST, ListAgents(**ref))
            ).result == "denied"
        async with connect(manager.path) as client:
            assert [
                c.launch_id
                for c in (await client.manage(Action.LIST, ListAgents(**ref))).children
            ] == [saved.launch_id]
            result = await client.manage(
                Action.REPLACE,
                ReplaceAgent(
                    **ref,
                    launch_id=saved.launch_id,
                    operation_id=uuid4(),
                    role="updated",
                ),
            )
            assert result.result == "ok"
            assert [
                c.launch_id
                for c in (await client.manage(Action.LIST, ListAgents(**ref))).children
            ] == [result.launch_id]
        release.put_nowait(None)
        await owner.reply(question, Kind.ANSWER, "yes")
        resumed = await manager.messages.get()
        ref = {
            "in_reply_to": resumed.message_id,
            "conversation_id": resumed.conversation_id,
            "delivery_attempt": resumed.delivery_attempt,
        }
        async with connect(manager.path) as client:
            stale = ReplaceAgent(
                **ref, launch_id=result.launch_id, operation_id=uuid4(), role="stale"
            )
            assert (await client.manage(Action.REPLACE, stale)).result == "denied"
            await team.release_children(receipt.task_id)
            assert [
                c.launch_id
                for c in (await client.manage(Action.LIST, ListAgents(**ref))).children
            ] == [result.launch_id]
            assert (
                await client.manage(
                    Action.SPAWN,
                    args.model_copy(update={**ref, "operation_id": uuid4()}),
                )
            ).result == "denied"
        await root.stop()
        await owner.send("saved", "still live")
        assert await worker.next() == "still live"
        snapshot = team.members
        (orphan,) = snapshot
        assert orphan.launch_id == result.launch_id
        successor = await team.replace(
            orphan,
            SpawnContract("saved"),
            display_name="New",
            purpose="Review",
            harness="cursor",
            config=clients.config("successor"),
        )
        assert snapshot == (orphan,)
        assert team.members == (successor,)
        await team.stop(successor)
        assert team.members == ()


async def test_only_host_can_read_member_handles(mesh: Mesh) -> None:
    team = Team(mesh)
    refused = asyncio.Event()

    async def inspect_team(_: str) -> None:
        with pytest.raises(LifecycleError, match="host authority"):
            _ = team.members
        refused.set()

    worker = Participant(inspect_team)
    await worker.spawn(mesh, "worker", durable=False, can_talk_to=["worker"])
    await worker.send("worker", "inspect")
    await refused.wait()
