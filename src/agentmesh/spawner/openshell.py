"""Opt into an exclusively managed, dedicated OpenShell workspace."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

from grpc.aio import Channel

from agentmesh.contract.relay import Setup, record
from agentmesh.credentials.grants import GrantPolicy
from agentmesh.credentials.openshell import OpenShellCredentials
from agentmesh.database.allocations import AllocationStore, open_allocations
from agentmesh.database.journal import open_journal
from agentmesh.runtimes.openshell import OpenShellRuntime
from agentmesh.runtimes.sandbox import Scope, UnresolvedAllocation
from agentmesh.settings.credentials import OpenShellSettings
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.grants import Grants, ProfiledFactory
from agentmesh.sidecar.sandbox import recover


class OpenShell(ProfiledFactory):
    """Run a prepared image using a borrowed gateway channel.

    Map each host profile name to a provider instance in this workspace.
    The worker checks the selected provider before allocating a sandbox.
    Keep the same private state directory for this agent on restart.
    """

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
        profiles: Mapping[str, str] | None = None,
    ) -> None:
        if not all(
            value.strip() for value in (gateway, workspace, image)
        ) or isinstance(argv, str):
            raise ValueError("expected a gateway, workspace, image and argument vector")
        self._profiles = dict(profiles or {})
        if any(
            not key.strip() or not value.strip()
            for key, value in self._profiles.items()
        ):
            raise ValueError("expected nonempty profile and provider names")
        self.argv = tuple(argv)
        record(Setup(argv=self.argv, challenge=uuid4()))
        self.gateway = gateway
        self.workspace = workspace
        self.channel = channel
        self.state = state.resolve()
        self.image = image
        self.settings = settings or OpenShellSettings()

    @property
    def profiles(self) -> frozenset[str]:
        return frozenset(self._profiles)

    @asynccontextmanager
    async def managed(
        self, agent: str
    ) -> AsyncGenerator[tuple[OpenShellRuntime[AllocationStore], Grants]]:
        async with self.open(agent) as runtime:
            with open_journal(runtime.store.engine) as journal:
                yield (
                    runtime,
                    Grants(
                        GrantPolicy(self.workspace, self._profiles),
                        OpenShellCredentials(
                            self.channel, journal, settings=self.settings
                        ),
                        journal,
                    ),
                )

    @asynccontextmanager
    async def open(
        self, agent: str
    ) -> AsyncGenerator[OpenShellRuntime[AllocationStore]]:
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
        async with self.managed(agent) as (runtime, grants):
            await recover(runtime, SidecarSettings().shutdown_timeout, grants)
