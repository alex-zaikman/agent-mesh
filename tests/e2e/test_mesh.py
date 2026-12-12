"""Verify mesh ownership and lifecycle through the pinned real server."""

import asyncio
import logging
import os
import signal
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from pydantic import RootModel

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.notices import NoticeKind
from agentmesh.spawner import (
    AgentNameInUse,
    AgentNotice,
    ServerExited,
    ShutdownTimeout,
    SpawnContract,
    StartedRuntime,
    open_mesh,
)
from agentmesh.spawner.revocation import logger as revocation_log
from tests.toolkit.clock import loop_clock
from tests.toolkit.daemons import DaemonProgram
from tests.toolkit.executables import StandIn
from tests.toolkit.logs import first_record
from tests.toolkit.processes import guard_process_test
from tests.toolkit.servers import pinned


async def test_broker_loss_interrupts_empty_mesh(reporting_broker: StandIn) -> None:
    config = pinned(executable=reporting_broker.executable)
    with pytest.raises(ServerExited) as error:
        async with open_mesh(config):
            os.kill(await reporting_broker.started(), signal.SIGKILL)
            await asyncio.Event().wait()
    assert error.value.returncode == -signal.SIGKILL
    async with open_mesh(pinned()):
        pass


async def test_readme_exchange() -> None:
    readme = Path(__file__).parents[2] / "README.md"
    code = readme.read_text().split("```python\n", 1)[1].split("```", 1)[0]
    namespace: dict[str, object] = {}
    exec(compile(code, str(readme), "exec"), namespace)  # noqa: S102 - repository README
    answer = await namespace["exchange"](pinned().executable, 5)  # type: ignore[not-callable]
    assert answer == namespace["Answer"](text="HELLO")  # type: ignore[not-callable]


async def test_turn_deadline_cancels_the_turn_and_dispatches_followup() -> None:
    entered = asyncio.Event()
    delivered = asyncio.Event()
    notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
    bridge_ready: asyncio.Future[BridgeClient] = (
        asyncio.get_running_loop().create_future()
    )

    async def handle(message: RootModel[str]) -> None:
        if message.root == "block":
            entered.set()
            await asyncio.Event().wait()
        delivered.set()

    @asynccontextmanager
    async def factory(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with (
            connect(path) as bridge,
            InProcessRuntime(RootModel[str], handle) as runtime,
        ):
            bridge_ready.set_result(bridge)
            yield StartedRuntime(runtime)

    settings = SidecarSettings(turn_timeout=2)
    async with open_mesh(pinned(), settings=settings) as mesh:
        await mesh.spawn(
            SpawnContract("worker", can_talk_to=("worker",)),
            factory,
            on_notice=notices.put_nowait,
        )
        bridge = await bridge_ready
        with loop_clock() as clock:
            receipt = await bridge.send_model("worker", RootModel("block"))
            await entered.wait()
            clock.advance(settings.turn_timeout)
            interrupted = await notices.get()
            assert interrupted.notice.kind is NoticeKind.TURN_INTERRUPTED
            assert interrupted.notice.envelope_id == receipt.message_id
            assert interrupted.correlation_id == receipt.correlation_id
            assert not delivered.is_set()
            await bridge.send_model("worker", RootModel("followup"))
            await delivered.wait()


async def test_stalled_factory_exit_reports_timeout_while_peer_keeps_running(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=revocation_log.name)
    exit_started = asyncio.Event()
    release = asyncio.Event()
    exit_finished = asyncio.Event()
    ready: asyncio.Future[BridgeClient] = asyncio.get_running_loop().create_future()
    peer_received: asyncio.Queue[str] = asyncio.Queue()

    async def handle(message: RootModel[str]) -> None:
        peer_received.put_nowait(message.root)

    @asynccontextmanager
    async def stalled(_: Path) -> AsyncGenerator[StartedRuntime]:
        async with InProcessRuntime(RootModel[str], handle) as runtime:
            try:
                yield StartedRuntime(runtime)
            finally:
                exit_started.set()
                await release.wait()
                exit_finished.set()

    @asynccontextmanager
    async def peer(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with (
            connect(path) as bridge,
            InProcessRuntime(RootModel[str], handle) as runtime,
        ):
            ready.set_result(bridge)
            yield StartedRuntime(runtime)

    settings = SidecarSettings(shutdown_timeout=1)
    async with open_mesh(pinned(), settings=settings) as mesh:
        blocked = await mesh.spawn(SpawnContract("blocked"), stalled)
        await mesh.spawn(SpawnContract("peer", can_talk_to=("peer",)), peer)
        bridge = await ready
        with loop_clock() as clock, first_record(revocation_log) as retired:
            stopping = asyncio.create_task(blocked.stop())
            try:
                await exit_started.wait()
                # The live broker can finish revocation while factory exit is held.
                await bridge.send_model("peer", RootModel("before timeout"))
                assert await peer_received.get() == "before timeout"
                await retired.wait()
                clock.advance(settings.shutdown_timeout)
                with pytest.raises(ShutdownTimeout):
                    await stopping
                await bridge.send_model("peer", RootModel("after timeout"))
                assert await peer_received.get() == "after timeout"
                with pytest.raises(AgentNameInUse):
                    await mesh.spawn(SpawnContract("blocked"), peer)
            finally:
                release.set()
                await exit_finished.wait()


@guard_process_test
async def test_daemon_loss_bounds_automatic_retirement(daemon: DaemonProgram) -> None:
    exiting = asyncio.Event()
    release = asyncio.Event()
    exit_finished = asyncio.Event()
    notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
    assignments: asyncio.Queue[Path] = asyncio.Queue()

    @asynccontextmanager
    async def factory(path: Path) -> AsyncGenerator[StartedRuntime]:
        assignments.put_nowait(path)
        async with daemon.runtime() as runtime:
            try:
                yield StartedRuntime(runtime)
            finally:
                exiting.set()
                await release.wait()
                exit_finished.set()

    settings = SidecarSettings(shutdown_timeout=2)
    async with open_mesh(pinned(), settings=settings) as mesh:
        launching = daemon.task(
            mesh.spawn(SpawnContract("worker"), factory, on_notice=notices.put_nowait)
        )
        path = await assignments.get()
        await daemon.observe("started")
        await daemon.command("ready")
        agent = await launching
        with loop_clock() as clock:
            await daemon.command("exit")
            try:
                await exiting.wait()
                clock.advance(settings.shutdown_timeout)
                exited = await notices.get()
                assert exited.notice.kind is NoticeKind.SIDECAR_EXITED
                assert exited.launch_id == agent.launch_id
                assert not path.exists()
                assert not agent.retry_runtime()
            finally:
                release.set()
                await exit_finished.wait()
        with pytest.raises(ShutdownTimeout):
            await agent.stop()
