"""Opt into one local Apple silicon VM per provider-free turn."""

import subprocess
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

from agentmesh.contract.relay import Setup, record
from agentmesh.database.allocations import open_allocations
from agentmesh.proc.tasks import run_blocking
from agentmesh.runtimes.microvm import MicroVMRuntime
from agentmesh.runtimes.sandbox import SandboxFactory, Scope, UnresolvedAllocation
from agentmesh.runtimes.vfkit import Assets, check_host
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
        check_host()
        host = await run_blocking(
            subprocess.check_output,
            ["/usr/sbin/ioreg", "-rd1", "-c", "IOPlatformExpertDevice"],
            text=True,
            timeout=5,
        )
        ids = [
            line.split('"')[-2]
            for line in host.splitlines()
            if '"IOPlatformUUID"' in line
        ]
        if len(ids) != 1 or not ids[0]:
            raise UnresolvedAllocation("unknown VM host")
        scope = Scope(
            gateway=f"vfkit:{ids[0]}", workspace=str(self.assets.image), agent=agent
        )
        with open_allocations(self.state, scope) as store:
            yield MicroVMRuntime(scope, store, self.state, self.assets, self.argv)

    async def reconcile(self, agent: str) -> None:
        async with self.open(agent) as runtime:
            await recover(runtime, SidecarSettings().shutdown_timeout)
