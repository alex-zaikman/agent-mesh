"""Build the expected wire traffic for the credential assignment fixture."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import ExitStack, closing
from dataclasses import dataclass
from uuid import UUID

from grpc.aio import Channel
from openshell._proto import datamodel_pb2 as dm
from openshell._proto import openshell_pb2 as pb
from sqlalchemy import URL, Engine

from agentmesh.credentials.grants import Grant
from agentmesh.credentials.journal import Action, Journal
from agentmesh.credentials.openshell import OpenShellCredentials
from agentmesh.database.connection import open_engine
from agentmesh.database.journal import MutationJournal, open_journal
from tests.toolkit.clock import Clock
from tests.toolkit.openshellpeer import Failure, OpenShellPeer

INITIAL_VERSION = 4
RECEIPT_ID = "gateway-receipt"


@dataclass
class CredentialHarness:
    peer: OpenShellPeer
    channel: Channel
    journal_url: URL
    journals: ExitStack
    clock: Clock
    grant: Grant

    def journal(self) -> Journal:
        return self.journals.enter_context(open_journal(self.journal_url))

    def client(self) -> OpenShellCredentials:
        return OpenShellCredentials(self.channel, self.journal(), clock=self.clock)

    def deadline_client(self) -> OpenShellCredentials:
        engine = self.journals.enter_context(open_engine(self.journal_url))
        journal = self.journals.enter_context(
            closing(DeadlineOnOwnershipRead(engine, self.clock))
        )
        return OpenShellCredentials(self.channel, journal, clock=self.clock)

    def snapshot(
        self,
        version: int = INITIAL_VERSION,
        *,
        providers: tuple[str, ...] = (),
        replace_id: str | None = None,
        before_response: Callable[[], None] | None = None,
        failure: Failure | None = None,
    ) -> None:
        sandbox = self.grant.binding.sandbox
        self.peer.expect(
            pb.GetSandboxRequest(
                workspace_scope=dm.WorkspaceSelector(workspace=sandbox.workspace),
                name=sandbox.name,
            ),
            failure
            or pb.SandboxResponse(
                sandbox=pb.Sandbox(
                    metadata=dm.ObjectMeta(
                        workspace=sandbox.workspace,
                        name=sandbox.name,
                        id=replace_id or sandbox.id,
                        resource_version=version,
                    ),
                    spec=pb.SandboxSpec(providers=providers),
                )
            ),
            before_response=before_response,
        )

    def snapshot_at_deadline(self) -> None:
        self.snapshot(before_response=self._expire_grant)

    def _expire_grant(self) -> None:
        self.clock.now = self.grant.deadline

    def mutation(
        self,
        action: Action,
        request_id: UUID,
        *,
        version: int = INITIAL_VERSION,
        outcome: Failure | None = None,
        receipt: pb.ProviderMutationReceipt | None = None,
    ) -> None:
        sandbox = self.grant.binding.sandbox
        if action is Action.ATTACH:
            request, response = (
                pb.AttachSandboxProviderRequest,
                pb.AttachSandboxProviderResponse,
            )
        else:
            request, response = (
                pb.DetachSandboxProviderRequest,
                pb.DetachSandboxProviderResponse,
            )
        self.peer.expect(
            request(
                workspace_scope=dm.WorkspaceSelector(workspace=sandbox.workspace),
                sandbox=sandbox.name,
                provider=self.grant.provider,
                request_id=str(request_id),
                expected_resource_version=version,
            ),
            outcome
            if outcome is not None
            else response(
                receipt=receipt if receipt is not None else self.receipt(action)
            ),
        )

    def status(
        self,
        action: Action,
        state: pb.ProviderReadinessState,
        *,
        receipt: pb.ProviderMutationReceipt | None = None,
    ) -> None:
        sandbox = self.grant.binding.sandbox
        self.peer.expect(
            pb.GetSandboxProviderStatusRequest(
                workspace_scope=dm.WorkspaceSelector(workspace=sandbox.workspace),
                sandbox=sandbox.name,
                provider=self.grant.provider,
                receipt_id=RECEIPT_ID,
            ),
            pb.GetSandboxProviderStatusResponse(
                status=pb.ProviderReadinessStatus(
                    receipt=receipt if receipt is not None else self.receipt(action),
                    state=state,
                )
            ),
        )

    def receipt(
        self, action: Action, *, receipt_id: str = RECEIPT_ID
    ) -> pb.ProviderMutationReceipt:
        sandbox = self.grant.binding.sandbox
        kind = (
            pb.PROVIDER_MUTATION_KIND_ATTACH
            if action is Action.ATTACH
            else pb.PROVIDER_MUTATION_KIND_DETACH
        )
        return pb.ProviderMutationReceipt(
            receipt_id=receipt_id,
            workspace=sandbox.workspace,
            provider=self.grant.provider,
            kind=kind,
            desired=pb.ProviderDesiredIdentity(
                sandbox=sandbox.name, sandbox_id=sandbox.id
            ),
        )

    async def prepare_attachment(self) -> UUID:
        self.snapshot()
        return await self.client().prepare_attach(self.grant, self.grant.binding)

    async def prepare_revocation(self, *, version: int = INITIAL_VERSION) -> UUID:
        self.snapshot(version)
        return await self.client().prepare_detach(self.grant, self.grant.binding)

    async def prepare_attached_revocation(self) -> UUID:
        await self.prepare_attachment()
        return await self.prepare_revocation()


class DeadlineOnOwnershipRead(MutationJournal):
    """Advance a controlled clock as the real ownership read finishes."""

    def __init__(self, engine: Engine, clock: Clock) -> None:
        super().__init__(engine)
        self.clock = clock

    def require_attachable(self, grant: Grant) -> None:
        super().require_attachable(grant)
        self.clock.now = grant.deadline
