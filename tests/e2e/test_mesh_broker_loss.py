"""Verify that broker loss ends active turns and pending launches."""

from __future__ import annotations

import asyncio
import signal
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from pydantic import RootModel

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.bus.errors import ConnectionClosed
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import (
    MeshClosed,
    ServerExited,
    SpawnContract,
    StartedRuntime,
    open_mesh,
    presets,
)
from tests.toolkit.executables import StandIn
from tests.toolkit.processes import guard_process_test, is_running, kill
from tests.toolkit.servers import pinned
from tests.toolkit.supervision import launch


class TestMeshBrokerLoss:
    @guard_process_test
    async def test_disconnect_before_broker_status_reports_only_broker_loss(
        self, reporting_broker: StandIn, delayed_broker_exit: asyncio.Event
    ) -> None:
        notices = []
        messages = asyncio.Queue()
        with pytest.raises(ServerExited) as error:
            async with open_mesh(
                pinned(executable=reporting_broker.executable)
            ) as mesh:
                await mesh.spawn(
                    SpawnContract("worker"),
                    launch(InProcessRuntime(RootModel[str], messages.put)),
                    on_notice=notices.append,
                )
                kill(await reporting_broker.started())
                try:
                    await asyncio.Event().wait()
                finally:
                    delayed_broker_exit.set()
        assert (error.value.returncode, notices) == (-signal.SIGKILL, [])

    @guard_process_test
    async def test_broker_status_before_runtime_exit_reports_only_broker_loss(
        self, reporting_broker: StandIn
    ) -> None:
        notices = []
        release = asyncio.Event()
        messages = asyncio.Queue()

        @asynccontextmanager
        async def held(_: Path) -> AsyncGenerator[StartedRuntime]:
            async with InProcessRuntime(RootModel[str], messages.put) as runtime:
                try:
                    yield StartedRuntime(runtime)
                finally:
                    await release.wait()

        with pytest.raises(ServerExited) as error:
            async with open_mesh(
                pinned(executable=reporting_broker.executable)
            ) as mesh:
                await mesh.spawn(
                    SpawnContract("worker"), held, on_notice=notices.append
                )
                kill(await reporting_broker.started())
                try:
                    await asyncio.Event().wait()
                finally:
                    release.set()
        assert (error.value.returncode, notices) == (-signal.SIGKILL, [])

    @guard_process_test
    async def test_broker_loss_cleans_up_active_turn_and_pending_spawn(
        self, reporting_broker: StandIn
    ) -> None:
        config = pinned(executable=reporting_broker.executable)
        active_ready: asyncio.Queue[tuple[Path, BridgeClient]] = asyncio.Queue()
        pending_ready: asyncio.Queue[tuple[Path, BridgeClient]] = asyncio.Queue()
        turn_entered = asyncio.Event()
        turn_exited = asyncio.Event()
        hold_turn = asyncio.Event()
        hold_startup = asyncio.Event()

        async def handle(_: RootModel[str]) -> None:
            try:
                turn_entered.set()
                await hold_turn.wait()
            finally:
                turn_exited.set()

        @asynccontextmanager
        async def active(path: Path) -> AsyncGenerator[StartedRuntime]:
            async with (
                connect(path) as bridge,
                InProcessRuntime(RootModel[str], handle) as runtime,
            ):
                active_ready.put_nowait((path, bridge))
                yield StartedRuntime(runtime)

        @asynccontextmanager
        async def gated(path: Path) -> AsyncGenerator[StartedRuntime]:
            async with (
                connect(path) as bridge,
                InProcessRuntime(RootModel[str], handle) as runtime,
            ):
                pending_ready.put_nowait((path, bridge))
                await hold_startup.wait()
                yield StartedRuntime(runtime)

        async with asyncio.TaskGroup() as group:
            with pytest.raises(ServerExited) as error:
                async with open_mesh(config) as mesh:
                    pid = await reporting_broker.started()
                    source = await mesh.spawn(
                        SpawnContract("active", can_talk_to=("active",)), active
                    )
                    active_path, active_bridge = await active_ready.get()
                    await mesh.start_task(
                        source,
                        "active",
                        RootModel("work"),
                        conversation=presets.notification(),
                    )
                    await turn_entered.wait()

                    async def spawn_while_broker_exits() -> None:
                        with pytest.raises(
                            (MeshClosed, ServerExited, ConnectionClosed)
                        ):
                            await mesh.spawn(SpawnContract("pending"), gated)

                    group.create_task(spawn_while_broker_exits())
                    pending_path, pending_bridge = await pending_ready.get()
                    kill(pid)
                    await asyncio.Event().wait()

        assert error.value.returncode == -signal.SIGKILL
        assert turn_exited.is_set()
        assert active_bridge.closed and pending_bridge.closed
        assert not active_path.parent.exists()
        assert not pending_path.parent.exists()
        assert not is_running(pid)
