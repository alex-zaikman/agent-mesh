"""Opt into one local Apple silicon VM per provider-free turn."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

from agentmesh.contract.relay import Setup, record
from agentmesh.database.allocations import open_allocations
from agentmesh.proc.tasks import run_blocking
from agentmesh.runtimes.microvm import MicroVMRuntime
from agentmesh.runtimes.sandbox import SandboxFactory, Scope
from agentmesh.runtimes.vfkit import Assets, host_id
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.sandbox import recover


class MicroVM(SandboxFactory):
    def __init__(
        self,
        *,
        state: Path,
        workspace: Path,
        vfkit: Path,
        kernel: Path,
        initrd: Path,
        argv: Sequence[str],
    ) -> None:
        self.state = state.resolve()
        self.assets = Assets(
            vfkit.resolve(), kernel.resolve(), initrd.resolve(), workspace.resolve()
        )
        if isinstance(argv, str):
            raise TypeError("expected a command vector")
        self.argv = tuple(argv)
        record(Setup(argv=self.argv, challenge=uuid4()))

    @asynccontextmanager
    async def open(self, agent: str) -> AsyncGenerator[MicroVMRuntime]:
        scope = Scope(
            gateway=await run_blocking(host_id),
            workspace=str(self.assets.image),
            agent=agent,
        )
        with open_allocations(self.state, scope) as store:
            yield MicroVMRuntime(scope, store, self.state, self.assets, self.argv)

    async def reconcile(self, agent: str) -> None:
        async with self.open(agent) as runtime:
            await recover(runtime, SidecarSettings().shutdown_timeout)
