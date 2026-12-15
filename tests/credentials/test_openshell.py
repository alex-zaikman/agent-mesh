"""OpenShell attachment and revocation follow durable, scoped receipts."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from uuid import UUID

import grpc
import pytest
from grpc.aio import AioRpcError
from openshell import from_grpc_error
from openshell._proto import openshell_pb2 as pb

from agentmesh.credentials.grants import (
    CredentialError,
    GrantDenied,
    ProviderVersion,
    TaskBinding,
)
from agentmesh.credentials.journal import Action
from agentmesh.credentials.openshell import (
    MINIMUM_REPLAY_WINDOW,
    Readiness,
    ReconciliationRequired,
    VersionConflict,
)
from tests.credentials.kit import (
    INITIAL_VERSION,
    RECEIPT_ID,
    CredentialHarness,
)
from tests.toolkit.grants import DEADLINE, PROVIDER
from tests.toolkit.openshellpeer import Failure

type PrepareIntent = Callable[[CredentialHarness], Awaitable[UUID]]


class TestOpenShellCredentials:
    async def test_attach_waits_for_ready_and_detach_waits_for_revoked(
        self, harness: CredentialHarness
    ) -> None:
        client = harness.client()
        attach_id = await harness.prepare_attachment()
        assert await client.observe(attach_id) is Readiness.PENDING
        harness.snapshot()
        harness.mutation(Action.ATTACH, attach_id)
        await client.apply(attach_id)
        await client.apply(attach_id)
        harness.status(Action.ATTACH, pb.PROVIDER_READINESS_STATE_PERSISTED)
        assert await client.observe(attach_id) is Readiness.PENDING
        harness.status(Action.ATTACH, pb.PROVIDER_READINESS_STATE_READY)
        assert await client.observe(attach_id) is Readiness.READY

        harness.clock.now = DEADLINE
        version = INITIAL_VERSION + 1
        detach_id = await harness.prepare_revocation(version=version)
        harness.snapshot(version)
        harness.mutation(Action.DETACH, detach_id, version=version)
        await client.apply(detach_id)
        await client.apply(detach_id)
        harness.status(Action.DETACH, pb.PROVIDER_READINESS_STATE_PENDING)
        assert await client.observe(detach_id) is Readiness.PENDING
        harness.status(Action.DETACH, pb.PROVIDER_READINESS_STATE_REVOKED)
        assert await client.observe(detach_id) is Readiness.REVOKED

    @pytest.mark.parametrize(
        ("action", "prepare"),
        [
            (Action.ATTACH, CredentialHarness.prepare_attachment),
            (Action.DETACH, CredentialHarness.prepare_attached_revocation),
        ],
    )
    async def test_lost_acknowledgement_replays_the_same_record_after_restart(
        self, harness: CredentialHarness, action: Action, prepare: PrepareIntent
    ) -> None:
        request_id = await prepare(harness)
        client = harness.client()
        harness.snapshot()
        harness.mutation(
            action, request_id, outcome=Failure(grpc.StatusCode.DEADLINE_EXCEEDED)
        )
        with pytest.raises(AioRpcError) as lost:
            await client.apply(request_id)
        assert lost.value.code() is grpc.StatusCode.DEADLINE_EXCEEDED

        journal = harness.journal()
        assert request_id in journal.requests()
        assert journal.load(request_id)[1] is None

        advanced = INITIAL_VERSION + 1
        harness.snapshot(advanced)
        harness.mutation(action, request_id)
        await harness.client().apply(request_id)
        assert journal.load(request_id)[1] == RECEIPT_ID

    @pytest.mark.parametrize(
        ("failure", "error"),
        [
            (
                Failure(grpc.StatusCode.ABORTED, "RESOURCE_VERSION_CONFLICT"),
                VersionConflict,
            ),
            (
                Failure(
                    grpc.StatusCode.FAILED_PRECONDITION, "REQUEST_OUTCOME_UNCERTAIN"
                ),
                ReconciliationRequired,
            ),
            (
                Failure(
                    grpc.StatusCode.UNAVAILABLE, "CONFIG_OPERATION_STORAGE_UNCERTAIN"
                ),
                ReconciliationRequired,
            ),
        ],
    )
    async def test_reports_change_conflicts_and_unresolved_admissions(
        self, harness: CredentialHarness, failure: Failure, error: type[Exception]
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot(INITIAL_VERSION + 1)
        harness.mutation(Action.ATTACH, request_id, outcome=failure)
        with pytest.raises(error):
            await harness.client().apply(request_id)
        assert await harness.client().observe(request_id) is Readiness.PENDING

    @pytest.mark.parametrize(
        "change_binding",
        [
            pytest.param(
                lambda binding: binding.model_copy(update={"task_id": "different"}),
                id="task",
            ),
            pytest.param(
                lambda binding: binding.model_copy(update={"agent_id": "different"}),
                id="agent",
            ),
            pytest.param(
                lambda binding: binding.model_copy(
                    update={
                        "sandbox": binding.sandbox.model_copy(
                            update={"id": "different"}
                        )
                    }
                ),
                id="sandbox",
            ),
        ],
    )
    async def test_refuses_an_assignment_with_a_different_binding(
        self,
        harness: CredentialHarness,
        change_binding: Callable[[TaskBinding], TaskBinding],
    ) -> None:
        grant = harness.grant
        binding = change_binding(grant.binding)
        with pytest.raises(GrantDenied):
            await harness.client().prepare_attach(grant, binding)
        assert harness.journal().requests() == set()

    async def test_refuses_a_replacement_gateway_sandbox(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot(replace_id="different")
        with pytest.raises(CredentialError, match="sandbox identity"):
            await harness.client().apply(request_id)

    async def test_refuses_a_provider_installed_outside_the_grant(
        self, harness: CredentialHarness
    ) -> None:
        harness.snapshot(providers=(PROVIDER,))
        grant = harness.grant
        with pytest.raises(GrantDenied):
            await harness.client().prepare_attach(grant, grant.binding)
        assert harness.journal().requests() == set()

    async def test_refuses_a_second_grant_for_the_dedicated_sandbox(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        other = type(harness.grant)(
            binding=harness.grant.binding,
            profile="other",
            provider="other-provider",
            deadline=harness.grant.deadline,
        )
        harness.snapshot()
        with pytest.raises(GrantDenied):
            await harness.client().prepare_attach(other, other.binding)
        assert harness.journal().requests() == {request_id}

    async def test_refuses_to_send_an_attach_at_the_deadline(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.clock.now = DEADLINE
        harness.snapshot()
        with pytest.raises(GrantDenied):
            await harness.client().apply(request_id)

    async def test_ready_does_not_admit_expired_work(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot()
        harness.mutation(Action.ATTACH, request_id)
        client = harness.client()
        await client.apply(request_id)
        harness.clock.now = DEADLINE
        harness.status(Action.ATTACH, pb.PROVIDER_READINESS_STATE_READY)
        with pytest.raises(GrantDenied):
            await client.observe(request_id)

    async def test_refuses_replay_after_revocation_has_started(
        self, harness: CredentialHarness
    ) -> None:
        attach_id = await harness.prepare_attachment()
        await harness.prepare_revocation()
        harness.snapshot()
        with pytest.raises(GrantDenied):
            await harness.client().apply(attach_id)

    @pytest.mark.parametrize(
        "age",
        [
            -timedelta(seconds=1),
            MINIMUM_REPLAY_WINDOW,
            MINIMUM_REPLAY_WINDOW + timedelta(seconds=1),
        ],
    )
    async def test_refuses_retry_outside_the_guaranteed_gateway_replay_window(
        self, harness: CredentialHarness, age: timedelta
    ) -> None:
        await harness.prepare_attachment()
        request_id = await harness.prepare_revocation()
        harness.clock.now += age
        harness.snapshot()
        with pytest.raises(ReconciliationRequired):
            await harness.client().apply(request_id)

    @pytest.mark.parametrize(
        ("action", "prepare", "state"),
        [
            (
                Action.ATTACH,
                CredentialHarness.prepare_attachment,
                pb.PROVIDER_READINESS_STATE_FAILED,
            ),
            (
                Action.ATTACH,
                CredentialHarness.prepare_attachment,
                pb.PROVIDER_READINESS_STATE_SUPERSEDED,
            ),
            (
                Action.ATTACH,
                CredentialHarness.prepare_attachment,
                pb.PROVIDER_READINESS_STATE_WITHHELD,
            ),
            (
                Action.ATTACH,
                CredentialHarness.prepare_attachment,
                pb.PROVIDER_READINESS_STATE_REVOKED,
            ),
            (
                Action.DETACH,
                CredentialHarness.prepare_attached_revocation,
                pb.PROVIDER_READINESS_STATE_READY,
            ),
            (
                Action.DETACH,
                CredentialHarness.prepare_attached_revocation,
                pb.PROVIDER_READINESS_STATE_SUPERSEDED,
            ),
        ],
    )
    async def test_refuses_to_complete_unsuccessful_receipts(
        self,
        harness: CredentialHarness,
        action: Action,
        prepare: PrepareIntent,
        state: pb.ProviderReadinessState,
    ) -> None:
        request_id = await prepare(harness)
        harness.snapshot()
        harness.mutation(action, request_id)
        client = harness.client()
        await client.apply(request_id)
        harness.status(action, state)
        assert await client.observe(request_id) is Readiness.FAILED

    @pytest.mark.parametrize(
        ("action", "prepare", "state"),
        [
            (
                Action.ATTACH,
                CredentialHarness.prepare_attachment,
                pb.PROVIDER_READINESS_STATE_READY,
            ),
            (
                Action.DETACH,
                CredentialHarness.prepare_attached_revocation,
                pb.PROVIDER_READINESS_STATE_REVOKED,
            ),
        ],
    )
    async def test_refuses_completion_from_a_different_receipt(
        self,
        harness: CredentialHarness,
        action: Action,
        prepare: PrepareIntent,
        state: pb.ProviderReadinessState,
    ) -> None:
        request_id = await prepare(harness)
        harness.snapshot()
        harness.mutation(action, request_id)
        client = harness.client()
        await client.apply(request_id)
        harness.status(
            action, state, receipt=harness.receipt(action, receipt_id="different")
        )
        with pytest.raises(CredentialError, match="different receipt"):
            await client.observe(request_id)

    async def test_does_not_acknowledge_an_attach_receipt_for_another_sandbox(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        receipt = harness.receipt(Action.ATTACH)
        receipt.desired.sandbox_id = "another-sandbox"
        harness.snapshot()
        harness.mutation(Action.ATTACH, request_id, receipt=receipt)
        client = harness.client()

        with pytest.raises(CredentialError, match="receipt does not match"):
            await client.apply(request_id)
        assert await client.observe(request_id) is Readiness.PENDING

    async def test_does_not_admit_work_from_ready_for_another_sandbox(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot()
        harness.mutation(Action.ATTACH, request_id)
        client = harness.client()
        await client.apply(request_id)
        receipt = harness.receipt(Action.ATTACH)
        receipt.desired.sandbox_id = "another-sandbox"
        harness.status(
            Action.ATTACH, pb.PROVIDER_READINESS_STATE_READY, receipt=receipt
        )

        with pytest.raises(CredentialError, match="receipt does not match"):
            await client.observe(request_id)

    async def test_ready_does_not_admit_work_while_revocation_is_pending(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot()
        harness.mutation(Action.ATTACH, request_id)
        client = harness.client()
        await client.apply(request_id)
        await harness.prepare_revocation(version=INITIAL_VERSION + 1)
        harness.status(Action.ATTACH, pb.PROVIDER_READINESS_STATE_READY)

        with pytest.raises(GrantDenied):
            await client.observe(request_id)

    async def test_does_not_send_attach_if_ownership_read_reaches_deadline(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot()
        client = harness.deadline_client()

        with pytest.raises(GrantDenied, match="expired"):
            await client.apply(request_id)
        assert await client.observe(request_id) is Readiness.PENDING

    async def test_does_not_admit_ready_if_ownership_read_reaches_deadline(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot()
        harness.mutation(Action.ATTACH, request_id)
        await harness.client().apply(request_id)
        harness.status(Action.ATTACH, pb.PROVIDER_READINESS_STATE_READY)
        client = harness.deadline_client()

        with pytest.raises(GrantDenied, match="expired"):
            await client.observe(request_id)

    async def test_preserves_error_details_from_a_foreign_domain(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        failure = Failure(
            grpc.StatusCode.ABORTED, "RESOURCE_VERSION_CONFLICT", domain="different"
        )
        harness.snapshot()
        harness.mutation(Action.ATTACH, request_id, outcome=failure)

        with pytest.raises(AioRpcError) as raised:
            await harness.client().apply(request_id)

        assert raised.value.code() is failure.code
        info = from_grpc_error(raised.value).error_info
        assert info is not None
        assert (info.reason, info.domain) == (failure.reason, failure.domain)

    async def test_does_not_record_attach_if_snapshot_reaches_deadline(
        self, harness: CredentialHarness
    ) -> None:
        harness.snapshot_at_deadline()

        with pytest.raises(GrantDenied, match="expired"):
            await harness.client().prepare_attach(harness.grant, harness.grant.binding)

        assert harness.journal().requests() == set()

    async def test_gateway_outage_does_not_undo_local_revocation(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot()
        harness.mutation(Action.ATTACH, request_id)
        client = harness.client()
        await client.apply(request_id)
        harness.snapshot(failure=Failure(grpc.StatusCode.UNAVAILABLE))

        with pytest.raises(AioRpcError) as raised:
            await client.prepare_detach(harness.grant, harness.grant.binding)
        assert raised.value.code() is grpc.StatusCode.UNAVAILABLE

        harness.status(Action.ATTACH, pb.PROVIDER_READINESS_STATE_READY)
        with pytest.raises(GrantDenied):
            await harness.client().observe(request_id)

        version = INITIAL_VERSION + 1
        detach_id = await harness.prepare_revocation(version=version)
        harness.snapshot(version)
        harness.mutation(Action.DETACH, detach_id, version=version)
        await client.apply(detach_id)
        harness.status(Action.DETACH, pb.PROVIDER_READINESS_STATE_REVOKED)
        assert await client.observe(detach_id) is Readiness.REVOKED


@pytest.mark.parametrize(
    ("identifier", "version"),
    [("another", 1), ("original", 2), ("", 1), ("original", 0)],
)
async def test_ready_requires_exact_preflight_version(
    harness: CredentialHarness, identifier: str, version: int
) -> None:
    client = harness.client()
    request = await harness.prepare_attachment()
    harness.snapshot()
    harness.mutation(Action.ATTACH, request)
    await client.apply(request)
    receipt = harness.receipt(Action.ATTACH)
    receipt.desired.provider_id = identifier
    receipt.desired.provider_resource_version = version
    harness.status(Action.ATTACH, pb.PROVIDER_READINESS_STATE_READY, receipt=receipt)
    with pytest.raises(GrantDenied):
        await client.status(request, ProviderVersion("original", 1))
    await harness.prepare_revocation(version=INITIAL_VERSION + 1)
