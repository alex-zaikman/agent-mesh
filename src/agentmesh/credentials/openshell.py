"""Attach approved providers through the optional OpenShell SDK."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta, tzinfo
from typing import TYPE_CHECKING, Protocol
from uuid import UUID, uuid4

from google.protobuf.struct_pb2 import Struct
from grpc import StatusCode
from grpc.aio import AioRpcError, Channel
from openshell import from_grpc_error
from openshell._proto import datamodel_pb2 as dm
from openshell._proto import openshell_pb2 as pb
from openshell._proto.openshell_pb2_grpc import OpenShellStub

from agentmesh.contract.sandbox import GATEWAY_ERROR_DOMAIN, SandboxIdentity
from agentmesh.credentials.grants import (
    CredentialError,
    Grant,
    GrantDenied,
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
from agentmesh.settings.credentials import OpenShellSettings
from agentmesh.telemetry.context import inject

if TYPE_CHECKING:
    from openshell._proto.openshell_pb2_grpc import OpenShellAsyncStub


class SnapshotObserver(Protocol):
    async def identity_conflict(self) -> None: ...
    async def observe_mount(self, config: Struct, admitting: bool) -> None: ...


# OpenShell 0.1.12 permits operators to reduce the replay window to one minute.
MINIMUM_REPLAY_WINDOW = timedelta(minutes=1)


class ProviderNotFound(GrantDenied):
    """Check the profile's provider name and gateway workspace."""


class ProviderLookupDenied(GrantDenied):
    """Check permission to read provider metadata in the workspace."""


class ProviderLookupFailed(CredentialError):
    """The gateway could not confirm provider metadata."""


class OpenShellCredentials:
    """Manage access for dedicated sandboxes allocated with non-reused names."""

    def __init__(
        self,
        channel: Channel,
        journal: Journal,
        *,
        settings: OpenShellSettings | None = None,
        clock: Callable[[tzinfo], datetime] = datetime.now,
    ) -> None:
        self._stub: OpenShellAsyncStub = OpenShellStub(channel)
        self._journal = journal
        self._timeout = (settings or OpenShellSettings()).rpc_timeout
        self._clock = clock

    async def check_provider(self, workspace: str, provider: str) -> ProviderVersion:
        """Check the selected workspace provider before allocating compute."""
        request = pb.GetProviderRequest(
            workspace_scope=dm.WorkspaceSelector(workspace=workspace), name=provider
        )
        try:
            result = await self._stub.GetProvider(
                request, metadata=tuple(inject().items()), timeout=self._timeout
            )
        except AioRpcError as error:
            match error.code():
                case StatusCode.NOT_FOUND:
                    raise ProviderNotFound from error
                case StatusCode.PERMISSION_DENIED | StatusCode.UNAUTHENTICATED:
                    raise ProviderLookupDenied from error
                case _:
                    raise ProviderLookupFailed from error
        metadata = result.provider.metadata
        if (metadata.workspace, metadata.name) != (workspace, provider):
            raise ProviderLookupFailed
        return ProviderVersion(metadata.id, metadata.resource_version)

    async def prepare_attach(
        self,
        grant: Grant,
        binding: TaskBinding,
        *,
        observer: SnapshotObserver | None = None,
    ) -> UUID:
        """Record an attach intent for a live grant on a dedicated sandbox."""
        grant.require_binding(binding)
        grant.require_live(self._clock(UTC))
        version, providers = await self._snapshot(
            binding.sandbox, observer, Action.ATTACH
        )
        now = self._clock(UTC)
        grant.require_live(now)
        if grant.provider in providers:
            raise GrantDenied("the provider is already attached to this sandbox")
        return await self._record(Action.ATTACH, grant, version, now)

    async def prepare_detach(
        self,
        grant: Grant,
        binding: TaskBinding,
        *,
        dedicated: bool = False,
        observer: SnapshotObserver | None = None,
    ) -> UUID:
        """Record a detach intent, including after the grant deadline."""
        grant.require_binding(binding)
        await run_blocking(self._journal.begin_revocation, grant)
        version, providers = await self._snapshot(
            binding.sandbox, observer, Action.DETACH
        )
        if dedicated and providers != (grant.provider,):
            raise ReconciliationRequired("cannot verify attachment")
        return await self._record(Action.DETACH, grant, version, self._clock(UTC))

    async def _record(
        self, action: Action, grant: Grant, version: int, now: datetime
    ) -> UUID:
        mutation = Mutation(
            request_id=uuid4(),
            action=action,
            grant=grant,
            resource_version=version,
            recorded_at=now,
        )
        await run_blocking(self._journal.record, mutation)
        return mutation.request_id

    async def apply(
        self, request_id: UUID, *, observer: SnapshotObserver | None = None
    ) -> str | None:
        """Submit a recorded intent or replay it verbatim if unacknowledged."""
        mutation, receipt_id = await run_blocking(self._journal.load, request_id)
        if receipt_id is not None:
            return

        await self._require_replayable(mutation, observer)
        try:
            receipt = await self._submit(mutation)
        except AioRpcError as error:
            if error.code() != StatusCode.UNAVAILABLE:
                raise
            await self._require_replayable(mutation, observer)
            receipt = await self._submit(mutation)
        self._check_receipt(mutation, receipt)
        await run_blocking(self._journal.acknowledge, request_id, receipt.receipt_id)
        return receipt.desired.attachment_epoch

    async def _require_replayable(
        self, mutation: Mutation, observer: SnapshotObserver | None
    ) -> None:
        grant = mutation.grant
        await self._snapshot(grant.binding.sandbox, observer, mutation.action)
        match mutation.action:
            case Action.ATTACH:
                await run_blocking(self._journal.require_attachable, grant)
                now = self._clock(UTC)
                grant.require_live(now)
            case Action.DETACH:
                now = self._clock(UTC)
        if not timedelta(0) <= now - mutation.recorded_at < MINIMUM_REPLAY_WINDOW:
            raise ReconciliationRequired(
                "the provider request is outside its replay window"
            )

    async def _submit(self, mutation: Mutation) -> pb.ProviderMutationReceipt:
        grant = mutation.grant
        sandbox = grant.binding.sandbox
        fields = {
            "sandbox": sandbox.name,
            "provider": grant.provider,
            "workspace_scope": dm.WorkspaceSelector(workspace=sandbox.workspace),
            "expected_resource_version": mutation.resource_version,
            "request_id": str(mutation.request_id),
        }
        try:
            match mutation.action:
                case Action.ATTACH:
                    response = await self._stub.AttachSandboxProvider(
                        pb.AttachSandboxProviderRequest(**fields),
                        metadata=tuple(inject().items()),
                        timeout=self._timeout,
                    )
                case Action.DETACH:
                    response = await self._stub.DetachSandboxProvider(
                        pb.DetachSandboxProviderRequest(**fields),
                        metadata=tuple(inject().items()),
                        timeout=self._timeout,
                    )
        except AioRpcError as error:
            if mapped := _mutation_error(error):
                raise mapped from error
            raise
        return response.receipt

    async def observe(self, request_id: UUID) -> Readiness:
        """Observe the receipt so the supervisor can sequence admission and release."""
        state, _ = await self.status(request_id)
        return state

    async def status(
        self, request_id: UUID, expected: ProviderVersion | None = None
    ) -> tuple[Readiness, str]:
        """Return the observed state and its validated desired epoch."""
        mutation, receipt_id = await run_blocking(self._journal.load, request_id)
        if receipt_id is None:
            return Readiness.PENDING, ""

        grant = mutation.grant
        sandbox = grant.binding.sandbox
        response = await self._stub.GetSandboxProviderStatus(
            pb.GetSandboxProviderStatusRequest(
                workspace_scope=dm.WorkspaceSelector(workspace=sandbox.workspace),
                sandbox=sandbox.name,
                provider=grant.provider,
                receipt_id=receipt_id,
            ),
            metadata=tuple(inject().items()),
            timeout=self._timeout,
        )
        status = response.status
        self._check_receipt(mutation, status.receipt)
        if status.receipt.receipt_id != receipt_id:
            raise CredentialError("the gateway returned a different receipt")

        epoch = status.receipt.desired.attachment_epoch
        match status.state, mutation.action:
            case pb.PROVIDER_READINESS_STATE_READY, Action.ATTACH:
                desired = status.receipt.desired
                if expected and expected != ProviderVersion(
                    desired.provider_id, desired.provider_resource_version
                ):
                    raise GrantDenied("provider changed during preparation")
                await run_blocking(self._journal.require_attachable, grant)
                grant.require_live(self._clock(UTC))
                return Readiness.READY, epoch
            case pb.PROVIDER_READINESS_STATE_REVOKED, Action.DETACH:
                return Readiness.REVOKED, epoch
            case (
                pb.PROVIDER_READINESS_STATE_PENDING
                | pb.PROVIDER_READINESS_STATE_PERSISTED,
                _,
            ):
                return Readiness.PENDING, epoch
            case _:
                return Readiness.FAILED, epoch

    async def _snapshot(
        self,
        sandbox: SandboxIdentity,
        observer: SnapshotObserver | None,
        action: Action,
    ) -> tuple[int, tuple[str, ...]]:
        response = await self._stub.GetSandbox(
            pb.GetSandboxRequest(
                workspace_scope=dm.WorkspaceSelector(workspace=sandbox.workspace),
                name=sandbox.name,
            ),
            metadata=tuple(inject().items()),
            timeout=self._timeout,
        )
        remote = response.sandbox
        if (
            not sandbox.matches(
                remote.metadata.workspace, remote.metadata.name, remote.metadata.id
            )
            or not remote.metadata.resource_version
            or not remote.HasField("spec")
        ):
            if observer is not None:
                await observer.identity_conflict()
            raise CredentialError("the gateway did not confirm the sandbox identity")
        if observer is not None:
            await observer.observe_mount(
                remote.spec.template.driver_config, action == Action.ATTACH
            )
        return remote.metadata.resource_version, tuple(remote.spec.providers)

    @staticmethod
    def _check_receipt(mutation: Mutation, receipt: pb.ProviderMutationReceipt) -> None:
        sandbox = mutation.grant.binding.sandbox
        kind = (
            pb.PROVIDER_MUTATION_KIND_ATTACH
            if mutation.action is Action.ATTACH
            else pb.PROVIDER_MUTATION_KIND_DETACH
        )
        if (
            not receipt.receipt_id
            or receipt.kind != kind
            or receipt.workspace != sandbox.workspace
            or receipt.desired.sandbox != sandbox.name
            or receipt.desired.sandbox_id != sandbox.id
            or receipt.provider != mutation.grant.provider
        ):
            raise CredentialError("the gateway receipt does not match the mutation")


def _mutation_error(error: AioRpcError) -> CredentialError | None:
    info = from_grpc_error(error).error_info
    if info is None or info.domain != GATEWAY_ERROR_DOMAIN:
        return None
    match error.code(), info.reason:
        case StatusCode.ABORTED, "RESOURCE_VERSION_CONFLICT":
            return VersionConflict("the sandbox version changed")
        case _, "REQUEST_OUTCOME_UNCERTAIN" | "CONFIG_OPERATION_STORAGE_UNCERTAIN":
            return ReconciliationRequired("the gateway could not confirm the mutation")
        case _:
            return None
