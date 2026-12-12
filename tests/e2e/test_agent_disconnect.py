"""Verify that a late stop preserves an agent's unexpected disconnect."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from pydantic import RootModel

from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.sidecar.notices import NoticeKind
from agentmesh.spawner import (
    AgentNotice,
    SidecarExited,
    SpawnContract,
    StartedRuntime,
    open_mesh,
)
from agentmesh.spawner import mesh as mesh_module
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.processes import guard_process_test
from tests.toolkit.servers import pinned


class TestAgentDisconnect:
    @guard_process_test
    async def test_stop_joins_disconnect_without_erasing_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        relay = BrokerRelay()
        # The mesh owns its endpoint. Route it through a real, controllable TCP peer.
        monkeypatch.setattr(mesh_module, "local_server", relay.open)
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
