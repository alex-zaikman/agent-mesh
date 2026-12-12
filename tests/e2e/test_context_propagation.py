"""Verify request context at real sidecar and runtime boundaries."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from pathlib import Path
from uuid import UUID, uuid7

from pydantic import RootModel

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.logs.context import correlation, current_correlation_id
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import Mesh, SpawnContract, StartedRuntime
from tests.toolkit.sidecars import Sidecars, socket_path

host_context: ContextVar[str] = ContextVar("host_context", default="unset")


class TestContextPropagation:
    async def test_sidecar_task_preserves_host_context_and_clears_request(
        self, sidecars: Sidecars
    ) -> None:
        observed: asyncio.Queue[tuple[str, UUID | None]] = asyncio.Queue()

        async def ignore(_: RootModel[str]) -> None:
            pass

        @asynccontextmanager
        async def factory(_: Path) -> AsyncGenerator[StartedRuntime]:
            observed.put_nowait((host_context.get(), current_correlation_id()))
            async with InProcessRuntime(RootModel[str], ignore) as runtime:
                yield StartedRuntime(runtime)

        ingress = uuid7()
        with (
            socket_path() as path,
            host_context.set("integration"),
            correlation(ingress),
        ):
            async with sidecars.supervise(SpawnContract("worker"), path, factory):
                assert await observed.get() == ("integration", None)
            assert current_correlation_id() == ingress
        assert (host_context.get(), current_correlation_id()) == ("unset", None)

    async def test_overlapping_turns_keep_context_across_futures_and_threads(
        self, mesh: Mesh
    ) -> None:
        callbacks: asyncio.Queue[tuple[str, UUID | None]] = asyncio.Queue()
        handlers: asyncio.Queue[tuple[str, UUID | None, UUID | None]] = asyncio.Queue()
        pending: asyncio.Queue[asyncio.Future[None]] = asyncio.Queue()
        connected: asyncio.Queue[BridgeClient] = asyncio.Queue()

        async def handle(message: RootModel[str]) -> None:
            completed: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            completed.add_done_callback(
                lambda _: callbacks.put_nowait((message.root, current_correlation_id()))
            )
            pending.put_nowait(completed)
            await completed
            handlers.put_nowait(
                (
                    message.root,
                    current_correlation_id(),
                    await asyncio.to_thread(current_correlation_id),
                )
            )

        @asynccontextmanager
        async def factory(path: Path) -> AsyncGenerator[StartedRuntime]:
            async with (
                connect(path) as bridge,
                InProcessRuntime(RootModel[str], handle) as runtime,
            ):
                connected.put_nowait(bridge)
                yield StartedRuntime(runtime)

        source = await mesh.spawn(
            SpawnContract("source", can_talk_to=("first", "second")), factory
        )
        await connected.get()
        await mesh.spawn(SpawnContract("first"), factory)
        await mesh.spawn(SpawnContract("second"), factory)
        first = await mesh.start_task(source, "first", RootModel("one"))
        first_finished = await pending.get()
        second = await mesh.start_task(source, "second", RootModel("two"))
        second_finished = await pending.get()

        assert current_correlation_id() is None
        second_finished.set_result(None)
        first_finished.set_result(None)

        assert [await callbacks.get(), await callbacks.get()] == [
            ("two", second.correlation_id),
            ("one", first.correlation_id),
        ]
        assert {await handlers.get(), await handlers.get()} == {
            ("one", first.correlation_id, first.correlation_id),
            ("two", second.correlation_id, second.correlation_id),
        }
        assert current_correlation_id() is None
