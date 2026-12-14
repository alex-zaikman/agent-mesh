"""Reconcile pending operations in the original workspace across ledger pages."""

from __future__ import annotations

import asyncio
from pathlib import Path

from agentmesh.contract.remote import Outcome
from agentmesh.database.evidence import PAGE_SIZE
from agentmesh.spawner import serve_worker
from agentmesh.steering.chat import Update
from tests.toolkit.chat import Workforce
from tests.toolkit.hub import PEER, ROUTE, hub, interrupted, previous_workspace


class TestRemoteRecovery:
    async def test_earlier_workspace_does_not_hide_or_redirect_current_evidence(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        async with (
            asyncio.timeout(20),
            hub(tmp_path) as (a, b),
            asyncio.TaskGroup() as group,
            team.configured(team.chat, "owner", local=False) as host,
        ):
            owner, worker, identity = await interrupted(a, b)
            await previous_workspace(owner, identity, PAGE_SIZE)
            evidence = Outcome(evidence=identity, received=True, effect="created")
            await worker.observe(evidence)
            group.create_task(serve_worker(b, "owner", ROUTE, team.staff["peer"].start))
            await host.team.attach_remote(a, "owner", PEER, ROUTE)
            assert (await owner.read(identity))[0].outcome == evidence
            await team.post(
                "old",
                Update(
                    f"{identity.operation} · Decision approved. Worker receipt confirmed. File effect created."
                ),
            )
            assert team.chat.posts.empty()
