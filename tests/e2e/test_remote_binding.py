"""Only accepted reservations bind a task to a remote launch."""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

from agentmesh.spawner import (
    Reason,
    Refused,
    SpawnContract,
    Team,
    open_mesh,
    presets,
    serve_worker,
)
from tests.toolkit.chat import Participant
from tests.toolkit.hub import PEER, ROUTE, hub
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
