"""Only accepted reservations bind a task to a remote launch."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from functools import partial
from pathlib import Path
from uuid import uuid4

import pytest

from agentmesh.broker.server import HOST
from agentmesh.contract.remote import Result
from agentmesh.spawner import (
    Kind,
    Reason,
    Refused,
    SpawnContract,
    Team,
    open_mesh,
    presets,
    serve_worker,
)
from agentmesh.spawner.remote import binding
from agentmesh.spawner.transport import RemoteUnavailable, Session
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.chat import Participant
from tests.toolkit.clock import loop_clock
from tests.toolkit.faults import endpoint, wait_for_late_join
from tests.toolkit.hub import (
    PEER,
    ROUTE,
    WorkerGate,
    assignment,
    controlled_worker,
    hub,
)
from tests.toolkit.servers import pinned


class TestRemoteBinding:
    async def test_refused_delegation_leaves_the_first_launch_unbound(
        self, tmp_path: Path
    ) -> None:
        root, manager, peer = Participant(), Participant(), Participant()
        manager.release.clear()
        async with (
            asyncio.timeout(18),
            hub(tmp_path) as (a, b),
            asyncio.TaskGroup() as group,
            open_mesh(pinned()) as mesh,
        ):
            requester = await mesh.spawn(SpawnContract("root", ["manager"]), root.start)
            await mesh.spawn(SpawnContract("manager", ["root", "peer"]), manager.start)
            team = Team(mesh)
            group.create_task(serve_worker(b, "owner", ROUTE, peer.start))
            proxy = await team.attach_remote(a, "owner", PEER, ROUTE)
            await mesh.start_task(
                requester,
                "manager",
                "run",
                delegates={"manager": presets.request_reply()},
            )
            parent = await manager.messages.get()
            stale = parent.model_copy(update={"message_id": uuid4()})
            refused = await manager.client.delegate("peer", "check", parent=stale)
            assert isinstance(refused, Refused) and refused.code == Reason.PERMISSION
            assert not team.tasks.bound(parent.task_id, "peer", proxy.launch_id)

            await manager.client.delegate("peer", "check", parent=parent)
            assert (await peer.messages.get()).in_reply_to == parent.message_id
            assert team.tasks.bound(parent.task_id, "peer", proxy.launch_id)

    async def test_failed_attach_releases_only_a_new_route(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(18),
            hub(tmp_path) as (a, b),
            asyncio.TaskGroup() as group,
            open_mesh(pinned()) as mesh,
        ):
            team = Team(mesh)
            broken = replace(a, password_file=tmp_path / "missing")
            with pytest.raises(FileNotFoundError):
                await team.attach_remote(broken, "incorrect", PEER, ROUTE)
            service = group.create_task(
                serve_worker(b, "owner", ROUTE, Participant().start)
            )
            proxy = await team.attach_remote(a, "owner", PEER, ROUTE)
            await proxy.stop()
            await service
            with pytest.raises(FileNotFoundError):
                await team.attach_remote(broken, "owner", PEER, ROUTE)
            with pytest.raises(ValueError, match="reserved remote route"):
                await team.attach_remote(a, "incorrect", PEER, ROUTE)

    async def test_owner_joining_on_the_last_probe_can_start_a_turn(
        self, tmp_path: Path
    ) -> None:
        actor = Participant()
        async with (
            asyncio.timeout(18),
            hub(tmp_path) as (a, b),
            endpoint(a) as (probes, _),
            asyncio.TaskGroup() as group,
        ):
            group.create_task(serve_worker(b, "owner", ROUTE, actor.start))
            await wait_for_late_join(probes)
            owner = Session(a, binding("owner", ROUTE), WorkerGate().owner)
            async with owner.open():
                assert await owner.call(assignment("first"), a.lease) == Result(ok=True)
                assert await actor.turns.get() == "first"

    async def test_cancelled_handshake_releases_the_name(self, tmp_path: Path) -> None:
        relay = BrokerRelay()
        async with (
            asyncio.timeout(18),
            hub(tmp_path) as (a, _),
            relay.forward(int(a.hub.split(":")[1])) as port,
            asyncio.TaskGroup() as group,
            open_mesh(pinned()) as mesh,
        ):
            team = Team(mesh)
            pending = group.create_task(
                team.attach_remote(
                    replace(a, hub=f"{HOST}:{port}"), "owner", PEER, ROUTE
                )
            )
            await relay.accepted.get()
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            local = await mesh.spawn(ROUTE, Participant().start)
            assert local.name == ROUTE.name

    async def test_new_wake_waits_for_cancelled_runtime_cleanup(
        self, tmp_path: Path
    ) -> None:
        async with (
            controlled_worker(tmp_path) as (worker, actor, gate),
            asyncio.TaskGroup() as group,
        ):
            first = group.create_task(worker.handle(assignment("first")))
            assert await actor.turns.get() == "first"
            first.cancel()
            await gate.closing.wait()
            actor.release.set()
            asyncio.get_running_loop().call_soon(gate.release.set)
            assert await worker.handle(assignment("next")) == Result(ok=True)
            assert await actor.turns.get() == "next"

    async def test_missing_reply_confirmation_fails_the_turn(
        self, tmp_path: Path
    ) -> None:
        async with controlled_worker(tmp_path) as (worker, actor, gate):
            gate.release.set()
            async with asyncio.TaskGroup() as group:
                turn = group.create_task(worker.handle(assignment("run")))
                await actor.reply(await actor.messages.get(), Kind.RESULT, "done")
                await gate.refused.wait()
                actor.release.set()
                assert await turn == Result(ok=False)

    async def test_grant_expiring_in_transit_does_not_start_a_turn(
        self, tmp_path: Path
    ) -> None:
        with loop_clock() as clock:
            async with controlled_worker(tmp_path) as (worker, actor, gate):
                actor.release.set()
                gate.release.set()
                gate.seconds = 1
                gate.before_grant = partial(clock.advance, gate.seconds)
                with pytest.raises(RemoteUnavailable):
                    await worker.handle(assignment("expired"))
                gate.before_grant = None
                assert await worker.handle(assignment("fresh")) == Result(ok=True)
                assert await actor.turns.get() == "fresh"
