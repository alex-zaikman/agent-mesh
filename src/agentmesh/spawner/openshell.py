"""Opt into an exclusively managed, provider-free OpenShell workspace."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

from grpc.aio import Channel

from agentmesh.contract.relay import Setup, record
from agentmesh.database.allocations import open_allocations
from agentmesh.runtimes.openshell import OpenShellRuntime
from agentmesh.runtimes.sandbox import SandboxFactory, Scope, UnresolvedAllocation
from agentmesh.settings.credentials import OpenShellSettings
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.sandbox import recover


class OpenShell(SandboxFactory):
    """Borrow a channel. Keep the same private directory for this agent on restart."""

    def __init__(
        self,
        channel: Channel,
        *,
        gateway: str,
        workspace: str,
        state: Path,
        image: str,
        argv: Sequence[str],
        settings: OpenShellSettings | None = None,
    ) -> None:
        if not all(
            value.strip() for value in (gateway, workspace, image)
        ) or isinstance(argv, str):
            raise ValueError("expected a gateway, workspace, image and argument vector")
        self.argv = tuple(argv)
        record(Setup(argv=self.argv, challenge=uuid4()))
        self.gateway = gateway
        self.workspace = workspace
        self.channel = channel
        self.state = state.resolve()
        self.image = image
        self.settings = settings or OpenShellSettings()

    @asynccontextmanager
    async def open(self, agent: str) -> AsyncGenerator[OpenShellRuntime]:
        scope = Scope(gateway=self.gateway, workspace=self.workspace, agent=agent)
        opened = False
        try:
            with open_allocations(self.state, scope) as store:
                opened = True
                yield OpenShellRuntime(
                    self.channel, scope, store, self.image, self.argv, self.settings
                )
        except Exception as error:
            if opened:
                raise
            raise UnresolvedAllocation("cannot open allocation store") from error

    async def reconcile(self, agent: str) -> None:
        """Recover interrupted allocations without spawning or accepting work."""
        async with self.open(agent) as runtime:
            await recover(runtime, SidecarSettings().shutdown_timeout)
