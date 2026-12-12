"""Operate an agent through the public mesh handle and the real broker."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from pydantic import RootModel

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import (
    AgentNotice,
    Mesh,
    NoticeKind,
    SpawnContract,
    StartedRuntime,
)
from tests.toolkit.daemons import daemon_program
from tests.toolkit.processes import guard_process_test


class TestAgentOperations:
    @guard_process_test
    async def test_retry_restores_delivery_on_the_same_handle_then_stop_releases_it(
        self, mesh: Mesh
    ) -> None:
        notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
        sockets: asyncio.Queue[Path] = asyncio.Queue()
        messages: asyncio.Queue[str] = asyncio.Queue()
        bridge_ready: asyncio.Future[BridgeClient] = (
            asyncio.get_running_loop().create_future()
        )

        async def handle(message: RootModel[str]) -> None:
            messages.put_nowait(message.root)

        @asynccontextmanager
        async def sender(path: Path) -> AsyncGenerator[StartedRuntime]:
            async with (
                connect(path) as bridge,
                InProcessRuntime(RootModel[str], handle) as runtime,
            ):
                bridge_ready.set_result(bridge)
                yield StartedRuntime(runtime)

        @asynccontextmanager
        async def recovered(_: Path) -> AsyncGenerator[StartedRuntime]:
            async with InProcessRuntime(RootModel[str], handle) as runtime:
                yield StartedRuntime(runtime)

        worker = SpawnContract("worker")
        source = await mesh.spawn(
            SpawnContract("sender", can_talk_to=(worker.name,)), sender
        )
        await bridge_ready

        async with daemon_program() as initial, daemon_program() as failing:
            runtimes = iter(
                (
                    initial.runtime(),
                    failing.runtime(),
                    InProcessRuntime(RootModel[str], handle),
                )
            )

            @asynccontextmanager
            async def factory(path: Path) -> AsyncGenerator[StartedRuntime]:
                sockets.put_nowait(path)
                async with next(runtimes) as runtime:
                    yield StartedRuntime(runtime)

            spawning = initial.task(
                mesh.spawn(worker, factory, on_notice=notices.put_nowait)
            )
            path = await sockets.get()
            await initial.observe("started")
            await initial.command("ready")
            agent = await spawning
            assert not agent.retry_runtime()

            await initial.command("exit")
            assert await sockets.get() == path
            await failing.observe("started")
            await failing.command("exit")
            failed = await notices.get()
            assert failed.notice.kind == NoticeKind.REPLACEMENT_FAILED
            assert failed.launch_id == agent.launch_id

            await mesh.start_task(source, worker.name, RootModel("queued while paused"))
            assert agent.retry_runtime()
            assert not agent.retry_runtime()
            assert await sockets.get() == path
            ready = await notices.get()
            assert ready.notice.kind == NoticeKind.REPLACEMENT_READY
            assert ready.launch_id == agent.launch_id
            assert ready.operation_id != failed.operation_id
            assert await messages.get() == "queued while paused"

            await agent.stop()
            assert not agent.retry_runtime()
            assert not path.parent.exists()
            successor = await mesh.spawn(worker, recovered)
            assert successor.launch_id != agent.launch_id
            await agent.stop()
            await mesh.start_task(
                source, worker.name, RootModel("delivered after name reuse")
            )
            assert await messages.get() == "delivered after name reuse"
