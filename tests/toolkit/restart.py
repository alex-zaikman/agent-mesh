"""Run one half of a durable CLI exchange in an independent interpreter."""

from __future__ import annotations

import asyncio
import fcntl
import json
import sys
from pathlib import Path

from agentmesh.contract.trace import DeliveryContext
from agentmesh.spawner import Action, ManagementPolicy, SpawnContract, Team, open_mesh
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.streams import consumer_state


async def phase(root: Path, opening: bool) -> None:
    clients = Harnesses(root)
    turns = asyncio.Queue()

    def observe(delivery: DeliveryContext, payload: str) -> None:
        turns.put_nowait((delivery.model_dump(mode="json"), payload))

    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        open_mesh(pinned(jetstream=True, store_dir=root / "broker")) as mesh,
    ):
        owner = await mesh.spawn_harness(
            SpawnContract("owner", ["worker"], durable=True),
            harness="codex",
            config=clients.config("owner"),
            on_turn=observe,
        )
        team = Team(mesh, capacity=2)
        contract = SpawnContract("worker", ["owner"], durable=True)
        options = {
            "display_name": "Worker",
            "purpose": "Work",
            "harness": "claude",
            "config": clients.config("worker"),
            "on_turn": observe,
            "can_manage_agents": ManagementPolicy(
                actions=frozenset({Action.LIST, Action.STOP})
            ),
        }
        worker = await team.spawn(contract, **options)
        if opening:
            worker = await team.replace(worker, contract, **options)
            with (clients.config("owner").workspace / "answer.lock").open("w") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                await mesh.start_task(owner, "worker", "first")
                await consumer_state(mesh, worker, 1, 0)
                await worker.stop()
            await consumer_state(mesh, owner, 1, 0)
            await consumer_state(mesh, worker, 1, 1)
        else:
            await consumer_state(mesh, worker, 2, 0)
            await consumer_state(mesh, owner, 2, 0)
        (root / f"{opening}.json").write_text(
            json.dumps([await turns.get(), await turns.get()])
        )


async def exchange(root: Path) -> list:
    result = []
    for opening in (True, False):
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "tests.toolkit.restart", str(root), str(opening)
        )
        try:
            assert await process.wait() == 0
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        result.extend(json.loads((root / f"{opening}.json").read_bytes()))
    return result


if __name__ == "__main__":
    asyncio.run(phase(Path(sys.argv[1]), sys.argv[2] == "True"))
