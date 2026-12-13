"""Launch a trusted manager that can create a single reviewer.

Use absolute paths. Provision unattended Codex access under
ROOT/{requester,manager,reviewer}/state/home/.codex before running.
"""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path

from agentmesh.spawner import (
    Action,
    HarnessConfig,
    HarnessProfile,
    ManagementPolicy,
    Refused,
    ServerConfig,
    SpawnContract,
    Team,
    open_mesh,
    presets,
)


async def run(server: Path, cli: Path, shim: Path, root: Path, question: str) -> str:
    def config(key: str) -> HarnessConfig:
        directory = root / key
        return HarnessConfig(
            executable=cli,
            shim=shim,
            workspace=directory / "work",
            state_dir=directory / "state",
            env={},
            role="Use mesh tools to answer the request with a result.",
        )

    profile = HarnessProfile(
        harness="codex",
        configure=lambda _: config("reviewer"),
        accepts=lambda provider: provider.model_dump(exclude_none=True) == {},
    )
    policy = ManagementPolicy(
        actions=frozenset(Action), profiles=frozenset({"review"}), max_children=1
    )
    result = asyncio.get_running_loop().create_future()
    async with open_mesh(ServerConfig(executable=server)) as mesh:
        team = Team(mesh, profiles={"review": profile}, capacity=3)
        requester = await team.spawn(
            SpawnContract("requester", ["manager"]),
            display_name="Requester",
            purpose="Collect results",
            harness="codex",
            config=config("requester"),
            on_turn=lambda _, payload: result.set_result(payload),
        )
        await team.spawn(
            SpawnContract("manager", ["requester", "reviewer"]),
            display_name="Manager",
            purpose="Coordinate review",
            harness="codex",
            config=config("manager"),
            can_manage_agents=policy,
        )
        sent = await mesh.start_task(
            requester,
            "manager",
            f"Spawn reviewer with harness review. Delegate this question and return the result to the original requester: {question}",
            conversation=presets.request_reply(),
            delegates={"manager": presets.request_reply()},
        )
        if isinstance(sent, Refused):
            raise RuntimeError(f"Task refused ({sent.code})")  # noqa: TRY004 - domain refusal
        try:
            return await asyncio.wait_for(result, 300)
        finally:
            await team.release_children(sent.task_id)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("server", "cli", "shim", "root"):
        parser.add_argument(name, type=Path)
    parser.add_argument("question")
    args = parser.parse_args()
    print(asyncio.run(run(**vars(args))))
