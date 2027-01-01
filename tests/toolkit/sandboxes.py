"""Model the remote compute boundary behind real OpenShell RPCs."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import grpc
from openshell._proto import datamodel_pb2 as dm
from openshell._proto import openshell_pb2 as pb

from tachles.contract.conversation import Kind
from tachles.contract.protocol import (
    FRAME_END,
    Delegation,
    Manage,
    Send,
    Sent,
    Wait,
    decode_response,
    encode_frame,
)
from tachles.contract.relay import (
    IDLE_COMMAND,
    RELAY_COMMAND,
    RelayExit,
    Setup,
    Start,
)
from tachles.contract.team import Action, ListAgents
from tachles.spawner.openshell import OpenShell
from tachles.spawner.placement import MicroVMPlacement
from tests.toolkit.openshellpeer import Failure, OpenShellPeer, serve_openshell

WORKSPACE = "mesh"


class Compute(OpenShellPeer):
    def __init__(self) -> None:
        super().__init__()
        self.resources: dict[str, pb.Sandbox] = {}
        self.created: asyncio.Queue[str] = asyncio.Queue()
        self.started: asyncio.Queue[Start] = asyncio.Queue()
        self.stopped: asyncio.Queue[str] = asyncio.Queue()
        self.deleted: asyncio.Queue[str] = asyncio.Queue()
        self.probe = asyncio.Event()
        self.probe.set()
        self.finish = asyncio.Event()
        self.finish.set()
        self.replied = asyncio.Event()
        self.after_reply = asyncio.Event()
        self.after_reply.set()
        self.delete = asyncio.Event()
        self.delete.set()
        self.omit_next_mount = False
        self.lose_create = False
        self.reject: Failure | None = None
        self.restrictions = []
        self.lose_delete = False
        self.stopping = asyncio.Event()
        self.stop = asyncio.Event()
        self.stop.set()
        self.lookup = asyncio.Event()
        self.lookup.set()
        self.looking_up = asyncio.Event()
        self.stop_failed = False
        self.conflict: str | None = None
        self.relay = "normal"
        self.executions = 0
        self.preparing = asyncio.Event()
        self.attached: asyncio.Queue[str] = asyncio.Queue()
        self.detached: asyncio.Queue[str] = asyncio.Queue()
        self.next_lookup: grpc.StatusCode | tuple[str, str] | None = None
        self.provider_id = str(uuid4())
        self.provider_version = 1
        self.lookups: list[tuple[str, str]] = []
        self.fail_status = False
        self.fail_read = False
        self.lost_attach = False
        self.lost_detach = False
        self.reject_detach = False
        self.version_conflict = False
        self.observing_detach = asyncio.Event()
        self.ready = asyncio.Event()
        self.ready.set()
        self.revoked = asyncio.Event()
        self.revoked.set()
        self.receipts: dict[str, pb.ProviderMutationReceipt] = {}

    async def GetProvider(
        self, request: pb.GetProviderRequest, context: grpc.aio.ServicerContext
    ) -> pb.ProviderResponse:
        workspace = request.workspace_scope.workspace
        name = request.name
        self.looking_up.set()
        await self.lookup.wait()
        self.lookups.append((workspace, name))
        outcome, self.next_lookup = self.next_lookup, None
        if isinstance(outcome, grpc.StatusCode):
            await context.abort(outcome, "private gateway diagnostic")
        elif outcome is not None:
            workspace, name = outcome
        return pb.ProviderResponse(
            provider=dm.Provider(
                metadata=dm.ObjectMeta(
                    workspace=workspace,
                    name=name,
                    id=self.provider_id,
                    resource_version=self.provider_version,
                )
            )
        )

    def mutate(
        self,
        request: pb.AttachSandboxProviderRequest | pb.DetachSandboxProviderRequest,
        kind: int,
    ) -> pb.ProviderMutationReceipt:
        if request.request_id in self.receipts:
            return self.receipts[request.request_id]
        sandbox = self.resources[request.sandbox]
        assert request.expected_resource_version == sandbox.metadata.resource_version
        sandbox.metadata.resource_version += 1
        sandbox.spec.provider_attachment_epoch = str(uuid4())
        if kind == pb.PROVIDER_MUTATION_KIND_ATTACH:
            sandbox.spec.providers.append(request.provider)
            self.attached.put_nowait(request.sandbox)
        else:
            sandbox.spec.providers.remove(request.provider)
            self.detached.put_nowait(request.sandbox)
        receipt = pb.ProviderMutationReceipt(
            workspace=sandbox.metadata.workspace,
            provider=request.provider,
            receipt_id=request.request_id,
        )
        receipt.kind = kind
        receipt.desired.provider_id = self.provider_id
        receipt.desired.provider_resource_version = self.provider_version
        receipt.desired.sandbox = request.sandbox
        receipt.desired.sandbox_id = sandbox.metadata.id
        receipt.desired.attachment_epoch = sandbox.spec.provider_attachment_epoch
        self.receipts[request.request_id] = receipt
        return receipt

    async def AttachSandboxProvider(
        self,
        request: pb.AttachSandboxProviderRequest,
        context: grpc.aio.ServicerContext,
    ) -> pb.AttachSandboxProviderResponse:
        receipt = self.mutate(request, pb.PROVIDER_MUTATION_KIND_ATTACH)
        if self.lost_attach:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "lost")
        return pb.AttachSandboxProviderResponse(receipt=receipt)

    async def DetachSandboxProvider(
        self,
        request: pb.DetachSandboxProviderRequest,
        context: grpc.aio.ServicerContext,
    ) -> pb.DetachSandboxProviderResponse:
        if self.reject_detach:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "unavailable")
        if self.version_conflict:
            self.version_conflict = False
            self.resources[request.sandbox].metadata.resource_version += 1
            self.expect(
                request, Failure(grpc.StatusCode.ABORTED, "RESOURCE_VERSION_CONFLICT")
            )
            return await self._respond(request, context)
        receipt = self.mutate(request, pb.PROVIDER_MUTATION_KIND_DETACH)
        if self.lost_detach:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "lost")
        return pb.DetachSandboxProviderResponse(receipt=receipt)

    async def GetSandboxProviderStatus(
        self,
        request: pb.GetSandboxProviderStatusRequest,
        context: grpc.aio.ServicerContext,
    ) -> pb.GetSandboxProviderStatusResponse:
        if self.fail_status:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "status unavailable")
        receipt = self.receipts[request.receipt_id]
        attach = receipt.kind == pb.PROVIDER_MUTATION_KIND_ATTACH
        if not attach:
            self.observing_detach.set()
        gate = self.ready if attach else self.revoked
        state = (
            pb.PROVIDER_READINESS_STATE_READY
            if attach
            else pb.PROVIDER_READINESS_STATE_REVOKED
        )
        return pb.GetSandboxProviderStatusResponse(
            status=pb.ProviderReadinessStatus(
                receipt=receipt,
                state=state if gate.is_set() else pb.PROVIDER_READINESS_STATE_PENDING,
            )
        )

    async def CreateSandbox(
        self, request: pb.CreateSandboxRequest, context: grpc.aio.ServicerContext
    ) -> pb.SandboxResponse:
        assert request.name not in self.resources and len(request.name) <= 19
        assert (
            tuple(request.spec.command) == IDLE_COMMAND and not request.spec.providers
        )
        if self.reject:
            self.expect(request, self.reject)
            return await self._respond(request, context)
        sandbox = pb.Sandbox(spec=request.spec)
        sandbox.metadata.name = request.name
        sandbox.metadata.workspace = request.workspace_scope.workspace
        sandbox.metadata.id = str(uuid4())
        sandbox.metadata.labels.update(request.labels)
        sandbox.metadata.resource_version = 1
        sandbox.spec.provider_attachment_epoch = str(uuid4())
        sandbox.status.phase = pb.SANDBOX_PHASE_READY
        sandbox.status.main_process_instance_id = str(uuid4())
        self.resources[request.name] = sandbox
        self.created.put_nowait(request.name)
        if self.lose_create:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "lost")
        return self._snapshot(sandbox)

    async def GetSandbox(
        self, request: pb.GetSandboxRequest, context: grpc.aio.ServicerContext
    ) -> pb.SandboxResponse:
        if self.fail_read:
            self.fail_read = False
            await context.abort(grpc.StatusCode.UNAVAILABLE, "lookup unavailable")
        if request.name not in self.resources:
            await context.abort(grpc.StatusCode.NOT_FOUND, "gone")
        return self._snapshot(self.resources[request.name])

    def _snapshot(self, sandbox: pb.Sandbox) -> pb.SandboxResponse:
        response = pb.SandboxResponse(sandbox=sandbox)
        if self.omit_next_mount:
            self.omit_next_mount = False
            alter_mount(response.sandbox, "missing")
        return response

    async def StopSandbox(
        self, request: pb.StopSandboxRequest, context: grpc.aio.ServicerContext
    ) -> pb.SandboxResponse:
        self.stopping.set()
        await self.stop.wait()
        if self.stop_failed:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "unknown")
        sandbox = self.resources[request.name]
        sandbox.status.phase = pb.SANDBOX_PHASE_STOPPED
        self.stopped.put_nowait(request.name)
        response = pb.SandboxResponse(sandbox=sandbox)
        if self.conflict == "stop":
            response.sandbox.metadata.id = str(uuid4())
        return response

    async def DeleteSandbox(
        self, request: pb.DeleteSandboxRequest, context: grpc.aio.ServicerContext
    ) -> pb.DeleteSandboxResponse:
        await self.delete.wait()
        if self.conflict == "late mount":
            self.resources[request.name].spec.template.ClearField("driver_config")
            return pb.DeleteSandboxResponse(
                outcome=pb.DELETION_OUTCOME_COMPLETED,
                sandbox_id=self.resources[request.name].metadata.id,
            )
        sandbox = self.resources.pop(request.name)
        assert sandbox.status.phase == pb.SANDBOX_PHASE_STOPPED
        self.deleted.put_nowait(request.name)
        if self.lose_delete:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "lost")
        return pb.DeleteSandboxResponse(
            outcome=pb.DELETION_OUTCOME_COMPLETED,
            sandbox_id=str(uuid4())
            if self.conflict == "delete"
            else sandbox.metadata.id,
        )

    async def ExecSandboxInteractive(
        self,
        request_iterator: AsyncIterator[pb.ExecSandboxInput],
        context: grpc.aio.ServicerContext,
    ) -> AsyncIterator[pb.ExecSandboxEvent]:
        hello = (await anext(request_iterator)).start
        assert (
            tuple(hello.command) == RELAY_COMMAND
            and hello.no_login_shell
            and not hello.tty
        )
        assert hello.sandbox in self.resources
        self.executions += 1
        setup = Setup.model_validate_json(await read_record(request_iterator))
        self.preparing.set()
        await self.probe.wait()
        if self.relay == "broken":
            yield stdout(b"bad")
            return
        yield stdout(setup.probe[:4])
        yield stdout(setup.probe[4:])
        if self.relay == "disconnected":
            return
        if self.relay == "premature":
            yield stdout(b"early")
        start = Start.model_validate_json(await read_record(request_iterator))
        self.started.put_nowait(start)
        yield stdout(start.admitted[:3])
        yield stdout(start.admitted[3:])
        await self.finish.wait()
        if self.relay == "restricted":
            for request in forbidden(start):
                yield stdout(encode_frame(request))
                self.restrictions.append(
                    decode_response(await read_record(request_iterator))
                )
        if self.relay in ("normal", "restricted", "unfinished"):
            delivery = start.delivery
            frame = encode_frame(
                Send(
                    id=1,
                    operation_id=uuid4(),
                    conversation_id=delivery.conversation_id,
                    in_reply_to=delivery.message_id,
                    action=Kind.RESULT,
                    payload=start.payload,
                )
            )
            yield stdout(frame[:1])
            yield stdout(frame[1:])
            if self.relay != "unfinished":
                reply = decode_response(await read_record(request_iterator))
                assert isinstance(reply, Sent)
                self.replied.set()
                await self.after_reply.wait()
        if self.relay == "truncated":
            yield stdout(b"{")
        if self.relay != "missing":
            yield pb.ExecSandboxEvent(
                exit=pb.ExecSandboxExit(
                    exit_code=RelayExit.CHILD if self.relay == "nonzero" else 0
                )
            )
        if self.relay == "lost":
            await context.abort(grpc.StatusCode.UNAVAILABLE, "lost final status")


def forbidden(start: Start) -> tuple[Wait, Manage, Send, Send]:
    delivery = start.delivery
    reference = ListAgents(
        conversation_id=delivery.conversation_id,
        in_reply_to=delivery.message_id,
        delivery_attempt=delivery.delivery_attempt,
    )
    return (
        Wait(id=2, timeout=0.0),
        Manage(
            id=3,
            action=Action.LIST,
            arguments=reference,
        ),
        Send(
            id=4,
            operation_id=uuid4(),
            conversation_id=delivery.conversation_id,
            in_reply_to=uuid4(),
            action=Kind.RESULT,
            payload="bad",
        ),
        Send(
            id=5,
            operation_id=uuid4(),
            conversation_id=delivery.conversation_id,
            in_reply_to=delivery.message_id,
            action=Delegation(delegate_to="stranger"),
            payload="bad",
        ),
    )


async def read_record(frames: AsyncIterator[pb.ExecSandboxInput]) -> bytes:
    data = bytearray()
    while not data.endswith(FRAME_END):
        data.extend((await anext(frames)).stdin)
    return bytes(data)


def stdout(data: bytes) -> pb.ExecSandboxEvent:
    return pb.ExecSandboxEvent(stdout=pb.ExecSandboxStdout(data=data))


@asynccontextmanager
async def compute(
    directory: Path,
    *,
    profiles: dict[str, str] | None = None,
    auth_profile: str | None = None,
) -> AsyncIterator[tuple[Compute, OpenShell]]:
    peer = Compute()
    async with serve_openshell(peer) as (_, channel):
        yield (
            peer,
            OpenShell(
                channel,
                gateway="local",
                profiles=profiles,
                auth_profile=auth_profile,
                workspace=WORKSPACE,
                state=directory,
                image="prepared",
                argv=("/bin/cat",),
            ),
        )


def worker_config(
    factory: OpenShell,
    profile: str | None = None,
    provider: str | None = None,
    *,
    enabled: bool = True,
) -> OpenShell:
    return OpenShell(
        factory.channel,
        gateway=factory.gateway,
        workspace=factory.workspace,
        state=factory.state,
        image=factory.image,
        argv=factory.argv,
        profiles={profile: provider} if profile and provider else None,
        auth_profile=profile if enabled else None,
    )


def alter_mount(remote: pb.Sandbox, fault: str) -> None:
    config = remote.spec.template.driver_config
    mounts = config["docker"]["mounts"]
    if fault == "extra":
        mounts.append(dict(mounts[0]))
    elif fault == "missing":
        config.Clear()
    else:
        mounts[0][fault] = True if fault == "read_only" else "different"


class PeerPlacement(MicroVMPlacement):
    """Exercise Team and its real guard against the local compute peer."""

    def __init__(self, backend: OpenShell) -> None:
        self.backend = backend

    def validate(self) -> None:
        assert self.backend.workspace == WORKSPACE

    async def prepare(self, member, harness, store, role, skills, keys) -> OpenShell:
        return self.backend
