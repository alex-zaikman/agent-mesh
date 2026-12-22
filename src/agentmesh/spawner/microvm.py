"""Opt into one local Apple silicon VM per provider-free turn."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import Path

from agentmesh.database.allocations import open_allocations
from agentmesh.proc.tasks import run_blocking
from agentmesh.runtimes.microvm import MicroVMRuntime
from agentmesh.runtimes.relay import checked_argv
from agentmesh.runtimes.sandbox import SandboxFactory, Scope
from agentmesh.runtimes.vfkit import MEMORY, Assets, host_id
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
        keys: Mapping[str, str] | None = None,
        memory: int | None = None,
        provider: bool = False,
    ) -> None:
        self.state = state.resolve()
        self.keys = None if keys is None else dict(keys)
        self.assets = Assets(
            vfkit.resolve(),
            kernel.resolve(),
            initrd.resolve(),
            workspace.resolve(),
            memory=MEMORY if memory is None else memory,
            provider=provider or self.keys is not None,
        )
        if isinstance(argv, str):
            raise TypeError("expected a command vector")
        self.argv = checked_argv(argv)

    @asynccontextmanager
    async def open(self, agent: str) -> AsyncGenerator[MicroVMRuntime]:
        scope = Scope(
            gateway=await run_blocking(host_id),
            workspace=str(self.assets.image),
            agent=agent,
        )
        with open_allocations(self.state, scope) as store:
            yield MicroVMRuntime(
                scope, store, self.state, self.assets, self.argv, self.keys
            )

    async def reconcile(self, agent: str) -> None:
        async with self.open(agent) as runtime:
            await recover(runtime, SidecarSettings().shutdown_timeout)
