"""OpenShell attachment and revocation follow durable, scoped receipts."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from uuid import UUID

import grpc
import pytest
from grpc.aio import AioRpcError
from openshell._proto import openshell_pb2 as pb

from agentmesh.credentials.grants import CredentialError, GrantDenied
from agentmesh.credentials.journal import Action
from agentmesh.credentials.openshell import (
    MINIMUM_REPLAY_WINDOW,
    Readiness,
    ReconciliationRequired,
    VersionConflict,
)
from tests.credentials.kit import (
    DEADLINE,
    INITIAL_VERSION,
    PROVIDER,
    RECEIPT_ID,
    CredentialHarness,
)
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
        assert journal.requests()[-1] == request_id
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
        ],
    )
    async def test_reports_change_conflicts_and_unresolved_admissions(
        self, harness: CredentialHarness, failure: Failure, error: type[CredentialError]
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot(INITIAL_VERSION + 1)
        harness.mutation(Action.ATTACH, request_id, outcome=failure)
        with pytest.raises(error):
            await harness.client().apply(request_id)
        assert await harness.client().observe(request_id) is Readiness.PENDING

    async def test_refuses_a_task_bound_to_another_sandbox(
        self, harness: CredentialHarness
    ) -> None:
        grant = harness.grant
        wrong_sandbox = grant.binding.sandbox.model_copy(update={"id": "different"})
        binding = grant.binding.model_copy(update={"sandbox": wrong_sandbox})
        with pytest.raises(GrantDenied):
            await harness.client().prepare_attach(grant, binding)
        assert harness.journal().requests() == ()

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
        assert harness.journal().requests() == ()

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
        assert harness.journal().requests() == (request_id,)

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

    async def test_refuses_retry_after_the_guaranteed_gateway_replay_window(
        self, harness: CredentialHarness
    ) -> None:
        await harness.prepare_attachment()
        request_id = await harness.prepare_revocation()
        harness.clock.now += MINIMUM_REPLAY_WINDOW + timedelta(seconds=1)
        harness.snapshot()
        with pytest.raises(ReconciliationRequired):
            await harness.client().apply(request_id)

    @pytest.mark.parametrize(
        "state",
        [
            pb.PROVIDER_READINESS_STATE_FAILED,
            pb.PROVIDER_READINESS_STATE_SUPERSEDED,
            pb.PROVIDER_READINESS_STATE_WITHHELD,
            pb.PROVIDER_READINESS_STATE_REVOKED,
        ],
    )
    async def test_never_admits_work_from_an_unsuccessful_attach_receipt(
        self, harness: CredentialHarness, state: pb.ProviderReadinessState
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot()
        harness.mutation(Action.ATTACH, request_id)
        client = harness.client()
        await client.apply(request_id)
        harness.status(Action.ATTACH, state)
        assert await client.observe(request_id) is Readiness.FAILED

    async def test_refuses_ready_from_a_different_receipt(
        self, harness: CredentialHarness
    ) -> None:
        request_id = await harness.prepare_attachment()
        harness.snapshot()
        harness.mutation(Action.ATTACH, request_id)
        client = harness.client()
        await client.apply(request_id)
        harness.status(
            Action.ATTACH,
            pb.PROVIDER_READINESS_STATE_READY,
            returned_receipt="different",
        )
        with pytest.raises(CredentialError, match="different receipt"):
            await client.observe(request_id)
