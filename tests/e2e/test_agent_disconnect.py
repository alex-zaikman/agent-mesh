"""Verify that later lifecycle events preserve an agent's disconnection."""

from __future__ import annotations

import asyncio
import logging
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from pydantic import RootModel

from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.sidecar.notices import NoticeKind
from agentmesh.spawner import (
    AgentNotice,
    ServerExited,
    SidecarExited,
    SpawnContract,
    StartedRuntime,
    open_mesh,
)
from agentmesh.spawner import storage as storage_module
from agentmesh.spawner.agent import logger as launch_logger
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.executables import StandIn
from tests.toolkit.logs import first_record
from tests.toolkit.processes import guard_process_test, kill
from tests.toolkit.servers import pinned
from tests.toolkit.supervision import launch


class TestAgentDisconnect:
    @guard_process_test
    async def test_stop_joins_disconnect_without_erasing_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        relay = BrokerRelay()
        # The mesh owns its endpoint. Route it through a real, controllable TCP peer.
        monkeypatch.setattr(storage_module, "mesh_server", relay.open)
        exiting = asyncio.Event()
        release = asyncio.Event()
        notices: list[AgentNotice] = []

        async def handle(_: RootModel[str]) -> None:
            pass

        @asynccontextmanager
        async def factory(_: Path) -> AsyncIterator[StartedRuntime]:
            async with InProcessRuntime(RootModel[str], handle) as runtime:
                try:
                    yield StartedRuntime(runtime)
                finally:
                    exiting.set()
                    await release.wait()

        async with open_mesh(pinned()) as mesh:
            contract = SpawnContract("worker")
            agent = await mesh.spawn(contract, factory, on_notice=notices.append)
            try:
                await relay.drop_next()
                await exiting.wait()
                # Stop closes admission before its first suspension releases the hook.
                asyncio.get_running_loop().call_soon(release.set)
                with pytest.raises(SidecarExited):
                    await agent.stop()
            finally:
                release.set()

            replacement = await mesh.spawn(contract, factory)
            await replacement.stop()
            assert [(item.launch_id, item.notice.kind) for item in notices] == [
                (agent.launch_id, NoticeKind.SIDECAR_EXITED)
            ]

    @guard_process_test
    async def test_broker_exit_preserves_an_already_settled_disconnect(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        reporting_broker: StandIn,
    ) -> None:
        relay = BrokerRelay()
        monkeypatch.setattr(storage_module, "mesh_server", relay.open)
        caplog.set_level(logging.WARNING, logger=launch_logger.name)
        config = pinned(executable=reporting_broker.executable)
        messages: asyncio.Queue[RootModel[str]] = asyncio.Queue()
        contract = SpawnContract("worker")

        with pytest.RaisesGroup(
            pytest.RaisesExc(
                ServerExited, check=lambda error: error.returncode == -signal.SIGKILL
            ),
            SidecarExited,
            flatten_subgroups=True,
        ):
            async with open_mesh(config) as mesh:
                pid = await reporting_broker.started()
                await mesh.spawn(
                    contract, launch(InProcessRuntime(RootModel[str], messages.put))
                )
                # The terminal launch record follows revocation and release of the name.
                with first_record(launch_logger) as retired:
                    await relay.drop_next()
                    await retired.wait()
                replacement = await mesh.spawn(
                    contract, launch(InProcessRuntime(RootModel[str], messages.put))
                )
                await replacement.stop()
                kill(pid)
                await asyncio.Event().wait()
