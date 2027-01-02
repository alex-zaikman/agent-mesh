"""Exercise a live manager with one held wake and a disk-backed task journal."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid4

from tachles.bridge.client import BridgeClient, connect
from tachles.contract.protocol import Manage
from tachles.contract.team import (
    ListAgents,
    ManagementResult,
    ReplaceAgent,
    SpawnAgent,
    StopAgent,
)
from tachles.spawner import (
    Action,
    Budget,
    HarnessProfile,
    HarnessSpec,
    ManagementPolicy,
    RuntimeFactory,
    SpawnContract,
    StartedRuntime,
    Team,
    open_mesh,
    presets,
)
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.meshes import Participant
from tests.toolkit.servers import pinned


@dataclass
class Manager:
    client: BridgeClient
    team: Team
    task_id: UUID
    ref: ListAgents
    path: Path
    starting: asyncio.Event
    ready: asyncio.Event
    exited: asyncio.Event
    view: Path
    stopping: asyncio.Event
    stopped: asyncio.Event
    starts: list[Path]
    stops: list[Path]

    async def operate(
        self, action: Action, mutation: SpawnAgent | StopAgent
    ) -> ManagementResult:
        """Drive the real authority directly so the test owns the caller's cancellation."""
        authority = self.team.tasks.authorities["manager"]
        assert authority.wake
        request = Manage(id=1, action=action, arguments=mutation)
        return await authority.handle(request, authority.wake, lambda: True)

    def request(self, name: str = "worker") -> SpawnAgent:
        return SpawnAgent(
            **self.ref.model_dump(),
            operation_id=uuid4(),
            name=name,
            role="Review",
            purpose="Review",
            harness="review",
        )

    def mutation(self, action: Action, worker: ManagementResult) -> StopAgent:
        if action == Action.STOP:
            return StopAgent(
                **self.ref.model_dump(),
                operation_id=uuid4(),
                launch_id=worker.launch_id,
            )
        return ReplaceAgent(
            **self.ref.model_dump(),
            operation_id=uuid4(),
            launch_id=worker.launch_id,
            role="Successor",
        )

    async def roster(self) -> list[UUID]:
        result = await self.client.manage(Action.LIST, self.ref)
        assert result.result == "ok"
        return [child.launch_id for child in result.children]


@contextmanager
def broken_view(view: Path) -> Iterator[None]:
    view.unlink()
    view.mkdir()
    try:
        yield
    finally:
        view.rmdir()


@asynccontextmanager
async def manager_wake(
    root: Path,
    *,
    timeout: float = 60,
    capacity: int = 2,
    fail_stop: bool = False,
    child: ManagementPolicy | None = None,
) -> AsyncGenerator[Manager]:
    clients = Harnesses(root)
    release = asyncio.Event()

    async def hold(_: str) -> None:
        await release.wait()

    manager = Participant(hold)
    worker = Participant()
    owner = Participant()
    ready = asyncio.Event()
    ready.set()
    starting = asyncio.Event()
    exited = asyncio.Event()
    stopping = asyncio.Event()
    stopped = asyncio.Event()
    stopped.set()
    starts: list[Path] = []
    stops: list[Path] = []

    @asynccontextmanager
    async def start_worker(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with worker.start(path) as runtime:
            starts.append(path)
            starting.set()
            await ready.wait()
            yield runtime
        stops.append(path)
        stopping.set()
        await stopped.wait()
        exited.set()
        if fail_stop:
            raise RuntimeError("worker shutdown failed")

    profile = HarnessProfile(
        harness="claude", configure=clients.config, accepts=lambda _: True
    )
    policy = ManagementPolicy(
        actions=frozenset(Action),
        profiles=frozenset({"review"}),
        max_children=capacity - 1,
        child=child,
    )
    views: dict[str, Path] = {}

    def build(spec: HarnessSpec) -> RuntimeFactory:
        assert spec.view
        views[spec.contract.name] = spec.view
        return manager.start if spec.contract.name == "manager" else start_worker

    async with open_mesh(
        pinned(jetstream=True, store_dir=root / "store"), runtime_builder=build
    ) as mesh:
        team = Team(mesh, profiles={"review": profile}, capacity=capacity)
        await owner.spawn(mesh, "owner", durable=False, can_talk_to=["manager"])
        await team.spawn(
            SpawnContract("manager", ["worker", "other"]),
            display_name="Manager",
            purpose="Manage",
            config=clients.config("manager"),
            harness="codex",
            can_manage_agents=policy,
        )
        receipt = await owner.send(
            "manager",
            "first",
            budget=Budget(timeout=timeout),
            delegates={"manager": presets.request_reply()},
        )
        wake = await manager.messages.get()
        ref = ListAgents(
            in_reply_to=wake.message_id,
            conversation_id=wake.conversation_id,
            delivery_attempt=wake.delivery_attempt,
        )
        async with connect(manager.path) as client:
            try:
                yield Manager(
                    client,
                    team,
                    receipt.task_id,
                    ref,
                    manager.path,
                    starting,
                    ready,
                    exited,
                    views["manager"],
                    stopping,
                    stopped,
                    starts,
                    stops,
                )
            finally:
                release.set()
                stopped.set()
