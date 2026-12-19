"""Coordinate provider access with a single dedicated allocation."""

from __future__ import annotations

import asyncio
from abc import abstractmethod
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import UUID

from agentmesh.contract.sandbox import POLL_SECONDS
from agentmesh.credentials.grants import (
    AuthBinding,
    Enrollment,
    Grant,
    GrantDenied,
    GrantPolicy,
    ProviderVersion,
    TaskBinding,
)
from agentmesh.credentials.journal import (
    Action,
    Journal,
    Mutation,
    Readiness,
    ReconciliationRequired,
    VersionConflict,
)
from agentmesh.proc.tasks import run_blocking
from agentmesh.runtimes.sandbox import (
    Allocation,
    Sandbox,
    SandboxFactory,
    SandboxRuntime,
    UnresolvedAllocation,
)
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names

if TYPE_CHECKING:
    from agentmesh.credentials.openshell import OpenShellCredentials


@dataclass(frozen=True)
class Grants:
    policy: GrantPolicy
    client: OpenShellCredentials
    journal: Journal

    auth_profile: str | None = None
    enrollment: Enrollment | None = None

    async def _lookup(
        self, workspace: str, profile: str
    ) -> tuple[str, ProviderVersion]:
        provider = self.policy.provider_for(profile)
        return provider, await self.client.check_provider(workspace, provider)

    async def resolve(
        self, workspace: str, profile: str
    ) -> tuple[AuthBinding, ProviderVersion]:
        provider, current = await self._lookup(workspace, profile)
        return current.bind(profile, provider), current

    async def check_provider(
        self, sandbox: Sandbox, profile: str
    ) -> tuple[UUID | None, ProviderVersion | None]:
        workspace = sandbox.allocation.scope.workspace
        if profile != self.auth_profile:
            await self._lookup(workspace, profile)
            return None, None
        if not self.enrollment:
            raise GrantDenied("auth volume not enrolled")
        binding, current = await self.resolve(workspace, profile)
        return self.enrollment.require(binding), current

    @ot.instrument(names.ATTACH)
    async def attach(
        self,
        sandbox: Sandbox,
        task: UUID,
        profile: str,
        deadline: datetime,
        expected: ProviderVersion | None = None,
    ) -> Grant:
        row = sandbox.allocation
        binding = TaskBinding(
            task_id=str(task), agent_id=row.scope.agent, sandbox=row.identity
        )
        grant = self.policy.authorize(
            binding,
            requested_profile=profile,
            approved_profile=profile,
            deadline=deadline,
            supervised=True,
        )
        for retry in (False, True):
            request = await self.client.prepare_attach(grant, binding, observer=sandbox)
            await sandbox.link_attach(request)
            try:
                epoch = await self.client.apply(request, observer=sandbox)
                if epoch:
                    sandbox.expect(grant.provider, epoch)
                break
            except VersionConflict:
                if retry:
                    raise
                await sandbox.verify()
        await self.ready(sandbox, grant, expected)
        return grant

    async def ready(
        self, sandbox: Sandbox, grant: Grant, expected: ProviderVersion | None = None
    ) -> None:
        request = sandbox.allocation.attach_request
        if request is None:
            raise GrantDenied("missing attachment request")
        if sandbox.allocation.volume and expected is None:
            raise GrantDenied("missing provider identity")
        await self._wait(sandbox, request, grant.provider, expected)
        await sandbox.verify()
        grant.require_live(datetime.now(UTC))

    async def _wait(
        self,
        sandbox: Sandbox,
        request: UUID,
        provider: str | None,
        expected: ProviderVersion | None = None,
    ) -> str:
        goal = Readiness.READY if provider else Readiness.REVOKED
        while True:
            state, epoch = await self.client.status(request, expected)
            if state not in (goal, Readiness.PENDING) or not epoch:
                raise ReconciliationRequired("provider status unavailable")
            sandbox.expect(provider, epoch)
            if state == goal:
                return epoch
            await asyncio.sleep(POLL_SECONDS)

    def _recover(self, row: Allocation) -> tuple[Grant | None, Mutation | None]:
        records = []
        for key in self.journal.requests(sandbox_id=row.identity.id):
            mutation, receipt = self.journal.load(key)
            binding = mutation.grant.binding
            if (
                binding.sandbox != row.identity
                or binding.agent_id != row.scope.agent
                or mutation.request_id != key
            ):
                raise UnresolvedAllocation(row.name)
            records.append((mutation, receipt))
        if not records and not row.attach_request and not row.detach_request:
            return None, None
        grant = next(
            (
                m.grant
                for m, _ in records
                if m.action == Action.ATTACH
                and (not row.attach_request or m.request_id == row.attach_request)
            ),
            None,
        )
        if not grant or any(m.grant != grant for m, _ in records):
            raise UnresolvedAllocation(row.name)
        self.journal.begin_revocation(grant)
        if not row.attach_request and any(
            receipt or m.action == Action.DETACH for m, receipt in records
        ):
            raise UnresolvedAllocation(row.name)
        detaches = [(m, receipt) for m, receipt in records if m.action == Action.DETACH]
        # A fresh intent supersedes a version conflict. Never order by UUID.
        if not detaches:
            if row.detach_request:
                raise UnresolvedAllocation(row.name)
            return grant, None
        detaches.sort(key=lambda record: record[0].resource_version)
        if len({m.resource_version for m, _ in detaches}) != len(detaches) or any(
            ack for _, ack in detaches[:-1]
        ):
            raise UnresolvedAllocation(row.name)
        detach, receipt = detaches[-1]
        if row.detach_request and (
            not receipt or detach.request_id != row.detach_request
        ):
            raise UnresolvedAllocation(row.name)
        return grant, detach

    @ot.instrument(names.DETACH)
    async def revoke(self, sandbox: Sandbox, grant: Grant | None = None) -> None:
        row = sandbox.allocation
        detach = None
        if grant is None:
            grant, detach = await run_blocking(self._recover, row)
            if not grant or row.detach_request or not row.attach_request:
                return
            if row.attach_epoch:
                sandbox.expect(grant.provider, row.attach_epoch)
        else:
            if (
                grant.binding.sandbox != row.identity
                or grant.binding.agent_id != row.scope.agent
            ):
                raise UnresolvedAllocation(row.name)
            await run_blocking(self.journal.begin_revocation, grant)
        for retry in (False, True):
            if detach and not retry:
                request = detach.request_id
            else:
                await sandbox.verify(detaching=grant.provider)
                request = await self.client.prepare_detach(
                    grant,
                    grant.binding,
                    dedicated=True,
                    observer=sandbox,
                )
            try:
                desired = await self.client.apply(request, observer=sandbox)
                if desired:
                    sandbox.expect(None, desired)
                break
            except VersionConflict:
                if retry:
                    raise
        epoch = await self._wait(sandbox, request, None)
        await sandbox.revoked(request, epoch)


class ProfiledFactory(SandboxFactory):
    @property
    @abstractmethod
    def profiles(self) -> frozenset[str]: ...

    @abstractmethod
    def managed(
        self, agent: str
    ) -> AbstractAsyncContextManager[tuple[SandboxRuntime, Grants]]: ...
