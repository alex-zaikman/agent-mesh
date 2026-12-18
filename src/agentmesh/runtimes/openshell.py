"""Own dedicated OpenShell compute. Only the trusted sidecar releases it."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from google.protobuf.struct_pb2 import Struct
from grpc import StatusCode
from grpc.aio import AioRpcError, Channel
from openshell import from_grpc_error
from openshell._proto import datamodel_pb2 as dm
from openshell._proto import openshell_pb2 as pb
from openshell._proto.openshell_pb2_grpc import OpenShellStub

from agentmesh.contract.relay import IDLE_COMMAND, RELAY_COMMAND, Setup, Start
from agentmesh.contract.sandbox import (
    GATEWAY_ERROR_DOMAIN,
    POLL_SECONDS,
    SandboxIdentity,
)
from agentmesh.runtimes.interactive import Interactive
from agentmesh.runtimes.sandbox import (
    Allocation,
    AllocationMode,
    AllocationResult,
    Allocations,
    SandboxError,
    Scope,
    StoredSandbox,
    UnresolvedAllocation,
)
from agentmesh.settings.credentials import OpenShellSettings
from agentmesh.telemetry.context import inject

if TYPE_CHECKING:
    from openshell._proto.openshell_pb2_grpc import OpenShellAsyncStub

logger = logging.getLogger(__name__)

LABEL = "agentmesh-allocation"
IDENTITY_CONFLICT = "mutation identity conflict"
MOUNT_CONFLICT = "auth mount conflict"
AUTH_TARGET = "/sandbox/auth"


@dataclass(frozen=True)
class AuthVolume:
    name: str
    workspace: str
    target: str = AUTH_TARGET

    @property
    def labels(self) -> dict[str, str]:
        return {
            "openshell.ai/sandbox-attachable": "true",
            "openshell.ai/sandbox-attachable-workspace": self.workspace,
        }


def volume_name(volume: UUID) -> str:
    return f"agentmesh-{volume.hex}"


def driver_config(volume: UUID | None) -> Struct:
    config = Struct()
    if volume:
        config.update(
            {
                "docker": {
                    "mounts": [
                        {
                            "type": "volume",
                            "source": volume_name(volume),
                            "target": AUTH_TARGET,
                            "read_only": False,
                        }
                    ]
                }
            }
        )
    return config


PROVISIONING = {pb.SANDBOX_PHASE_PROVISIONING, pb.SANDBOX_PHASE_STARTING}


def rejected(error: AioRpcError) -> bool:
    details = from_grpc_error(error)
    info = details.error_info
    # Only original-request validation that precedes persistence proves absence.
    return (
        error.code() == StatusCode.INVALID_ARGUMENT
        and info is not None
        and info.domain == GATEWAY_ERROR_DOMAIN
        and info.reason == "INVALID_ARGUMENT"
        and bool(details.field_violations)
        and all(
            item.field in {"spec.template.image", "request_id", "name"}
            for item in details.field_violations
        )
    )


class UnconfirmedAttachment(UnresolvedAllocation):
    """An unconfirmed provider transition requires replay before containment."""


class OpenShellRuntime[Store: Allocations]:
    def __init__(
        self,
        channel: Channel,
        scope: Scope,
        store: Store,
        image: str,
        argv: tuple[str, ...],
        settings: OpenShellSettings,
    ) -> None:
        self.stub: OpenShellAsyncStub = OpenShellStub(channel)
        self.scope = scope
        self.workspace = dm.WorkspaceSelector(workspace=scope.workspace)
        self.store = store
        self.image = image
        self.argv = argv
        self.timeout = settings.rpc_timeout

    def new(
        self, attempt: UUID, mode: AllocationMode = AllocationMode.PROVIDER_FREE
    ) -> OpenShellSandbox:
        return OpenShellSandbox(
            self,
            Allocation(scope=self.scope, attempt=attempt, mode=mode),
        )

    async def pending(self) -> AsyncIterator[OpenShellSandbox]:
        for row in await self.store.pending():
            yield OpenShellSandbox(self, row, recovering=True)


class OpenShellSandbox(StoredSandbox):
    def __init__(
        self,
        runtime: OpenShellRuntime,
        allocation: Allocation,
        *,
        recovering: bool = False,
    ) -> None:
        super().__init__(runtime.store, allocation, recovering)
        self.runtime = runtime
        self.conflict = (
            allocation.unresolved
            if allocation.unresolved in (MOUNT_CONFLICT, IDENTITY_CONFLICT)
            else None
        )
        self.submitted = recovering
        self.recovering = recovering
        self.stream: Interactive | None = None
        self.providers: tuple[str, ...] = ()
        self.expected_epoch: str | None = None

    async def link_attach(self, request: UUID) -> None:
        await self._save(attach_request=request)

    def expect(self, provider: str | None, epoch: str) -> None:
        if self.allocation.mode != AllocationMode.PROFILED or not epoch:
            raise UnresolvedAllocation(self.allocation.name)
        providers = (provider,) if provider else ()
        if (
            self.expected_epoch
            and self.providers == providers
            and self.expected_epoch != epoch
        ):
            raise UnresolvedAllocation(self.allocation.name)
        self.providers = providers
        self.expected_epoch = epoch

    async def verify(self, *, detaching: str | None = None) -> None:
        if await self._read(detaching=detaching) != pb.SANDBOX_PHASE_READY:
            raise SandboxError("sandbox unavailable")
        if not detaching:
            self._require_mount()
        # Preserve the verified epoch before a child can outlive its supervisor.
        if self.providers and not self.allocation.attach_epoch:
            await self._save(attach_epoch=self.expected_epoch)

    async def revoked(self, request: UUID, epoch: str) -> None:
        self.expect(None, epoch)
        await self._save(detach_request=request, epoch=epoch)

    async def unresolved(self, reason: str) -> None:
        if not self.reserved or self.allocation.result:
            return
        reason = self.conflict or self.allocation.unresolved or reason
        if self.allocation.unresolved != reason:
            if self.conflict:
                logger.error(
                    "unresolved OpenShell attempt=%s reason=%s",
                    self.allocation.attempt,
                    self.conflict,
                )
            await self._save(unresolved=reason)

    async def identity_conflict(self) -> None:
        self.conflict = IDENTITY_CONFLICT
        await self.unresolved(IDENTITY_CONFLICT)

    def _require_identity(self) -> None:
        # A later lookup by name cannot explain a conflicting mutation target.
        if self.conflict == IDENTITY_CONFLICT:
            raise UnresolvedAllocation(self.allocation.name)

    def _require_mount(self) -> None:
        if self.conflict:
            raise UnresolvedAllocation(self.allocation.name)

    async def observe_mount(self, config: Struct, admitting: bool = False) -> None:
        self._require_identity()
        if config != driver_config(self.allocation.volume):
            self.conflict = MOUNT_CONFLICT
            await self.unresolved(MOUNT_CONFLICT)
        if admitting:
            self._require_mount()

    async def allocate(self, volume: UUID | None = None) -> SandboxIdentity:
        if self.reserved:
            raise SandboxError("allocation already used")
        if volume is not None:
            if not self.allocation.allows_auth_volume:
                raise SandboxError("auth mount requires a profiled allocation")
            self.allocation = self.allocation.model_copy(update={"volume": volume})
        runtime = self.runtime
        row = self.allocation
        request = pb.CreateSandboxRequest(
            workspace_scope=runtime.workspace,
            name=row.name,
            request_id=str(row.attempt),
            labels={LABEL: str(row.attempt)},
            spec=pb.SandboxSpec(
                template=pb.SandboxTemplate(image=runtime.image),
                command=IDLE_COMMAND,
                restart_policy=pb.SANDBOX_RESTART_POLICY_NEVER,
            ),
        )
        if volume:
            request.spec.template.driver_config.CopyFrom(driver_config(volume))
        await self._reserve()
        self.submitted = True
        try:
            response = await runtime.stub.CreateSandbox(
                request, metadata=tuple(inject().items()), timeout=runtime.timeout
            )
        except AioRpcError as error:
            if rejected(error):
                self.submitted = False
            raise
        await self._verify(response.sandbox)
        self._require_mount()
        await self._wait_ready()
        return self.allocation.identity

    async def _verify(
        self, remote: pb.Sandbox, *, detaching: str | None = None
    ) -> None:
        config = remote.spec.template.driver_config
        try:
            changes = self._identity_changes(remote, detaching=detaching)
        except UnconfirmedAttachment:
            await self.observe_mount(config)
            raise
        except UnresolvedAllocation:
            await self.identity_conflict()
            raise
        await self.observe_mount(config)
        if changes:
            await self._save(**changes)

    def _identity_changes(
        self, remote: pb.Sandbox, *, detaching: str | None = None
    ) -> dict[str, str | None]:
        row = self.allocation
        meta = remote.metadata
        providers = self.providers
        expected = self.expected_epoch or row.epoch
        if detaching:
            if row.mode != AllocationMode.PROFILED or not row.attach_request:
                raise UnresolvedAllocation(row.name)
            # A lost attach reply permits detaching this provider only. It
            # supplies no epoch evidence for execution or containment.
            providers = (detaching,)
            expected = self.expected_epoch
        if (
            not meta.id
            or meta.workspace != row.scope.workspace
            or meta.name != row.name
            or meta.labels.get(LABEL) != str(row.attempt)
            or not meta.resource_version
            or not remote.HasField("spec")
            or remote.spec.restart_policy != pb.SANDBOX_RESTART_POLICY_NEVER
        ):
            raise UnresolvedAllocation(row.name)
        if row.sandbox_id and not row.identity.matches(
            meta.workspace, meta.name, meta.id
        ):
            raise UnresolvedAllocation(row.name)
        instance = remote.status.main_process_instance_id
        epoch = remote.spec.provider_attachment_epoch
        if row.instance and instance and row.instance != instance:
            raise UnresolvedAllocation(row.name)
        if (
            providers
            and not remote.spec.providers
            and row.attach_request
            and not row.stop_request
        ):
            raise UnconfirmedAttachment(row.name)
        if tuple(remote.spec.providers) != providers or (
            expected and expected != epoch
        ):
            raise UnresolvedAllocation(row.name)
        if remote.status.phase == pb.SANDBOX_PHASE_READY and (
            not instance or not epoch
        ):
            raise UnresolvedAllocation(row.name)
        if (
            not row.sandbox_id
            or (instance and not row.instance)
            or (epoch and not row.epoch)
        ):
            return {
                "sandbox_id": meta.id,
                "instance": instance or row.instance,
                "epoch": epoch or row.epoch,
            }
        return {}

    async def _read(self, *, detaching: str | None = None) -> int:
        row = self.allocation
        self._require_identity()
        try:
            response = await self.runtime.stub.GetSandbox(
                pb.GetSandboxRequest(
                    workspace_scope=self.runtime.workspace, name=row.name
                ),
                metadata=tuple(inject().items()),
                timeout=self.runtime.timeout,
            )
        except AioRpcError as error:
            if error.code() != StatusCode.NOT_FOUND:
                raise
            self._require_mount()
            if row.delete_request and row.released and row.stopped:
                await self._save(result=AllocationResult.DELETED, unresolved=None)
                return pb.SANDBOX_PHASE_DELETING
            raise UnresolvedAllocation(row.name) from None
        await self._verify(response.sandbox, detaching=detaching)
        return response.sandbox.status.phase

    async def _wait_provisioned(self, phase: int) -> int:
        while phase in PROVISIONING:
            await asyncio.sleep(POLL_SECONDS)
            phase = await self._read()
        return phase

    async def _wait_ready(self) -> None:
        phase = await self._read()
        if await self._wait_provisioned(phase) != pb.SANDBOX_PHASE_READY:
            raise SandboxError("sandbox unavailable")
        self._require_mount()

    async def prepare_bridge(self, deadline: float) -> None:
        if (
            self.recovering
            or not self.submitted
            or self.stream is not None
            or self.allocation.stop_request
        ):
            raise SandboxError("sandbox unavailable")
        await self._wait_ready()
        request = pb.ExecSandboxRequest(
            workspace_scope=self.runtime.workspace,
            sandbox=self.allocation.name,
            command=RELAY_COMMAND,
            no_login_shell=True,
            request_id=str(uuid4()),
        )
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise TimeoutError
        self.stream = Interactive(
            self.runtime.stub.ExecSandboxInteractive(
                metadata=tuple(inject().items()), timeout=remaining
            )
        )
        await self.stream.prepare(
            request, Setup(argv=self.runtime.argv, challenge=uuid4())
        )

    def can_start(self) -> bool:
        return self.stream is not None and self.stream.can_start()

    def start(self, work: Start) -> None:
        if self.stream is None:
            raise SandboxError("bridge unavailable")
        self.stream.start(work)

    async def exchange(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if self.stream is None:
            raise SandboxError("bridge unavailable")
        await self.stream.exchange(reader, writer)

    def interrupt(self) -> None:
        if self.stream:
            self.stream.call.cancel()

    async def stop(self) -> None:
        if not self.reserved or self.allocation.result:
            return
        if not self.submitted:
            await self._save(result=AllocationResult.NOT_CREATED)
            return
        row = self.allocation
        # The pre-attach epoch cannot identify the target of a containment stop.
        if row.attach_request and not row.detach_request and not self.expected_epoch:
            raise UnconfirmedAttachment(row.name)
        phase = await self._read()
        if self.allocation.result:
            return
        if self.allocation.stopped:
            if phase != pb.SANDBOX_PHASE_STOPPED and not (
                self.allocation.delete_request and phase == pb.SANDBOX_PHASE_DELETING
            ):
                raise UnresolvedAllocation(self.allocation.name)
            return
        phase = await self._wait_provisioned(phase)
        if phase not in (pb.SANDBOX_PHASE_STOPPING, pb.SANDBOX_PHASE_STOPPED):
            token = self.allocation.stop_request or uuid4()
            if not self.allocation.stop_request:
                await self._save(stop_request=token)
            response = await self.runtime.stub.StopSandbox(
                pb.StopSandboxRequest(
                    workspace_scope=self.runtime.workspace,
                    name=self.allocation.name,
                    request_id=str(token),
                ),
                metadata=tuple(inject().items()),
                timeout=self.runtime.timeout,
            )
            await self._verify(response.sandbox)
        while await self._read() != pb.SANDBOX_PHASE_STOPPED:
            await asyncio.sleep(POLL_SECONDS)
        await self._save(stopped=True)

    async def release(self) -> None:
        self._require_mount()
        if not self.allocation.stopped or (
            self.allocation.attach_request and not self.allocation.detach_request
        ):
            raise UnresolvedAllocation(self.allocation.name)
        if not self.allocation.released:
            if await self._read() != pb.SANDBOX_PHASE_STOPPED:
                raise UnresolvedAllocation(self.allocation.name)
            self._require_mount()
            await self._save(released=True)

    async def destroy(self) -> None:
        self._require_mount()
        row = self.allocation
        if row.result:
            return
        if not row.stopped or not row.released:
            raise UnresolvedAllocation(row.name)
        phase = await self._read()
        if self.allocation.result:
            return
        self._require_mount()
        if phase == pb.SANDBOX_PHASE_STOPPED:
            token = row.delete_request or uuid4()
            if not row.delete_request:
                await self._save(delete_request=token)
            response = await self.runtime.stub.DeleteSandbox(
                pb.DeleteSandboxRequest(
                    workspace_scope=self.runtime.workspace,
                    name=row.name,
                    request_id=str(token),
                ),
                metadata=tuple(inject().items()),
                timeout=self.runtime.timeout,
            )
            absent = response.outcome == pb.DELETION_OUTCOME_ALREADY_ABSENT
            if response.sandbox_id != ("" if absent else row.sandbox_id):
                await self.identity_conflict()
                raise UnresolvedAllocation(row.name)
        elif phase != pb.SANDBOX_PHASE_DELETING or not row.delete_request:
            raise UnresolvedAllocation(row.name)
        while not self.allocation.result:
            await self._read()
            self._require_mount()
            if not self.allocation.result:
                await asyncio.sleep(POLL_SECONDS)
