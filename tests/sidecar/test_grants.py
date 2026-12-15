"""Check trusted admission and persistent provider recovery."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from uuid import uuid4

import pytest
from grpc.aio import AioRpcError

from agentmesh.contract.protocol import Reason, Received
from agentmesh.contract.sandbox import SandboxIdentity
from agentmesh.contract.spawn import SpawnContract
from agentmesh.credentials.grants import (
    CredentialError,
    Grant,
    GrantDenied,
    TaskBinding,
)
from agentmesh.database.tasks import JournalUnavailable
from agentmesh.runtimes.openshell import MOUNT_CONFLICT, driver_config, logger
from agentmesh.runtimes.sandbox import AllocationMode, UnresolvedAllocation
from agentmesh.sidecar.sandbox import cleanup
from agentmesh.sidecar.tasks import Handoff, Preparation, open_tasks
from tests.toolkit.clock import loop_clock
from tests.toolkit.databases import interrupt_commit
from tests.toolkit.grants import DEADLINE, PROFILE, PROVIDER
from tests.toolkit.sandboxes import compute, worker_config
from tests.toolkit.sidecars import opening_delivery, unused_publisher

WORKER = SpawnContract("worker")


async def test_recheck_worker_policy_and_final_start(tmp_path: Path) -> None:
    async with open_tasks(tmp_path) as owner:
        with owner.register(WORKER.name, unused_publisher, frozenset({PROFILE})):
            item = await opening_delivery(owner, WORKER, PROFILE)
            prepared = await owner.admit(
                item, WORKER, lambda: True, wake=True, prepare=True
            )
            assert isinstance(prepared, Preparation) and prepared.profile == PROFILE
    async with open_tasks(tmp_path) as owner:
        with owner.register(WORKER.name, unused_publisher):
            assert (
                await owner.admit(item, WORKER, lambda: True, wake=True, prepare=True)
                == Reason.PERMISSION
            )
            ordinary = await opening_delivery(owner, WORKER)
            assert isinstance(
                await owner.admit(ordinary, WORKER, lambda: True, wake=False), Received
            )
        with owner.register(WORKER.name, unused_publisher, frozenset({PROFILE})):
            assert (
                await owner.admit(item, WORKER, lambda: True, wake=False)
                == Reason.PERMISSION
            )
            assert (
                await owner.admit(
                    item,
                    SpawnContract("another"),
                    lambda: True,
                    wake=True,
                    prepare=True,
                )
                == Reason.PERMISSION
            )
            grant = Grant(
                binding=TaskBinding(
                    task_id=str(item.envelope.task_id),
                    agent_id=WORKER.name,
                    sandbox=SandboxIdentity(
                        workspace="mesh", name="test", id="sandbox"
                    ),
                ),
                profile=PROFILE,
                provider=PROVIDER,
                deadline=DEADLINE,
            )
            with pytest.raises(InterruptedError):
                await owner.admit(
                    item,
                    WORKER,
                    lambda: True,
                    wake=True,
                    handoff=Handoff(grant, lambda _: False),
                )
            async with owner.mutation(item.envelope.task_id) as task:
                assert task.turn_usage[0] == 0
            assert isinstance(
                await owner.admit(
                    item,
                    WORKER,
                    lambda: True,
                    wake=True,
                    handoff=Handoff(grant, lambda _: True),
                ),
                Received,
            )


async def test_changed_attach_epoch_blocks_execution_and_stop(tmp_path: Path) -> None:
    async with (
        compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
        factory.managed("worker") as (runtime, grants),
    ):
        sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
        identity = await sandbox.allocate()
        grant = await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE)
        peer.resources[identity.name].spec.provider_attachment_epoch = str(uuid4())
        with pytest.raises(UnresolvedAllocation):
            await grants.ready(sandbox, grant)
        with pytest.raises(UnresolvedAllocation):
            await cleanup(sandbox, 10, grants, grant)
        assert (peer.executions, peer.stopped.qsize(), peer.deleted.qsize()) == (
            0,
            0,
            0,
        )


async def test_unlinked_intent_is_retired_without_submission(tmp_path: Path) -> None:
    async with compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory):
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            binding = TaskBinding(
                task_id="task", agent_id="worker", sandbox=await sandbox.allocate()
            )
            grant = grants.policy.authorize(
                binding,
                requested_profile=PROFILE,
                approved_profile=PROFILE,
                deadline=DEADLINE,
                supervised=True,
            )
            await grants.client.prepare_attach(grant, binding)
        await factory.reconcile("worker")
        async with factory.managed("worker") as (_, grants):
            with pytest.raises(GrantDenied):
                grants.journal.require_attachable(grant)
        assert (peer.receipts, peer.resources) == ({}, {})


@pytest.mark.parametrize("lost", ["attach", "detach"])
async def test_recover_lost_reply_without_fresh_attachment(
    tmp_path: Path, lost: str
) -> None:
    async with compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory):
        peer.lost_attach = lost == "attach"
        peer.lost_detach = lost == "detach"
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            await sandbox.allocate()
            with pytest.raises(AioRpcError):
                grant = await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE)
                await grants.revoke(sandbox, grant)
        peer.lost_detach = False
        await factory.reconcile("worker")
        assert (
            peer.attached.qsize(),
            peer.detached.qsize(),
            peer.executions,
            peer.resources,
        ) == (1, 1, 0, {})


async def test_recover_saved_proof_after_conflict_and_stop(tmp_path: Path) -> None:
    async with compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory):
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            await sandbox.allocate()
            grant = await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE)
            peer.version_conflict = True
            await grants.revoke(sandbox, grant)
            await sandbox.stop()
        peer.receipts.clear()
        await factory.reconcile("worker")
        assert (peer.detached.qsize(), peer.stopped.qsize(), peer.resources) == (
            1,
            1,
            {},
        )


@pytest.mark.parametrize(("change", "stops"), [(False, 1), (True, 0)])
async def test_unconfirmed_revocation_never_releases(
    tmp_path: Path, change: bool, stops: int
) -> None:
    async with (
        compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory),
        factory.managed("worker") as (runtime, grants),
    ):
        sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
        identity = await sandbox.allocate()
        grant = await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE)
        peer.revoked.clear()
        with loop_clock() as clock:
            operation = asyncio.create_task(cleanup(sandbox, 10, grants, grant))
            await peer.observing_detach.wait()
            if change:
                peer.resources[identity.name].spec.provider_attachment_epoch = str(
                    uuid4()
                )
            clock.advance(9)
            with pytest.raises(UnresolvedAllocation):
                await operation
        assert (
            peer.stopped.qsize(),
            sandbox.allocation.released,
            peer.deleted.qsize(),
        ) == (stops, False, 0)


async def test_recovery_contains_verified_attachment_when_detach_fails(
    tmp_path: Path,
) -> None:
    async with compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory):
        peer.reject_detach = True
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            identity = await sandbox.allocate()
            grant = await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE)
            with pytest.raises(AioRpcError):
                await grants.revoke(sandbox, grant)
        with pytest.raises(UnresolvedAllocation):
            await factory.reconcile("worker")
        assert (peer.stopped.qsize(), peer.deleted.qsize()) == (1, 0)
        assert await peer.stopped.get() == identity.name


async def test_recovery_quarantines_changed_attach_epoch(tmp_path: Path) -> None:
    async with compute(tmp_path, profiles={PROFILE: PROVIDER}) as (peer, factory):
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            identity = await sandbox.allocate()
            await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE)
        peer.resources[identity.name].spec.provider_attachment_epoch = str(uuid4())
        with pytest.raises(UnresolvedAllocation):
            await factory.reconcile("worker")
        assert (peer.detached.qsize(), peer.stopped.qsize(), peer.deleted.qsize()) == (
            0,
            0,
            0,
        )


@pytest.mark.parametrize(
    ("profile", "provider"), [("alias", PROVIDER), (PROFILE, "another")]
)
async def test_rebinding_refused_after_disabled_recovery(
    tmp_path: Path, profile: str, provider: str
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        first = await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, expected = await grants.check_provider(sandbox, PROFILE)
            await sandbox.allocate(volume)
            await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE, expected)
        with pytest.raises(UnresolvedAllocation):
            await factory.prepare_auth_volume("worker")
        disabled = worker_config(factory)
        await disabled.reconcile("worker")
        assert peer.detached.qsize() == 1 and not peer.resources
        changed = worker_config(factory, profile, provider)
        with pytest.raises(GrantDenied):
            await changed.prepare_auth_volume("worker")
        async with changed.managed("worker") as (runtime, grants):
            with pytest.raises(GrantDenied):
                await grants.check_provider(
                    runtime.new(uuid4(), AllocationMode.PROFILED), profile
                )
        assert await factory.prepare_auth_volume("worker") == first


@pytest.mark.parametrize(
    ("provider_id", "version"), [("replacement", 1), ("", 1), ("original", 0)]
)
async def test_provider_identity_required_before_compute(
    tmp_path: Path, provider_id: str, version: int
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        peer.provider_id = "original"
        async with factory.managed("worker") as (runtime, grants):
            with pytest.raises(GrantDenied):
                await grants.check_provider(
                    runtime.new(uuid4(), AllocationMode.PROFILED), PROFILE
                )
        first = await factory.prepare_auth_volume("worker")
        peer.provider_id = provider_id
        peer.provider_version = version
        with pytest.raises(GrantDenied):
            await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            with pytest.raises(GrantDenied):
                await grants.check_provider(
                    runtime.new(uuid4(), AllocationMode.PROFILED), PROFILE
                )
        peer.provider_id = "original"
        peer.provider_version = 2
        assert await factory.prepare_auth_volume("worker") == first
        assert peer.created.empty()


async def test_mount_conflict_contains_original_and_survives_restart(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, expected = await grants.check_provider(sandbox, PROFILE)
            identity = await sandbox.allocate(volume)
            grant = await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE, expected)
            await sandbox.unresolved("TimeoutError")
            remote = peer.resources[identity.name]
            remote.spec.template.ClearField("driver_config")
            with pytest.raises(UnresolvedAllocation):
                await grants.ready(sandbox, grant, expected)
            assert (
                logger.name,
                logging.ERROR,
                f"unresolved OpenShell attempt={sandbox.allocation.attempt} reason={MOUNT_CONFLICT}",
            ) in caplog.record_tuples
            remote.spec.template.driver_config.CopyFrom(driver_config(volume))
            peer.stop.clear()
            with pytest.RaisesGroup(UnresolvedAllocation):
                async with asyncio.TaskGroup() as group:
                    group.create_task(cleanup(sandbox, 10, grants, grant))
                    await peer.stopping.wait()
                    assert peer.detached.get_nowait() == identity.name
                    peer.stop.set()
        with pytest.raises(UnresolvedAllocation):
            await worker_config(factory).reconcile("worker")
        assert sandbox.allocation.stopped and not sandbox.allocation.released
        assert peer.deleted.empty() and peer.executions == 0


async def test_enrollment_cancellation_releases_lock_without_binding(
    tmp_path: Path,
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        peer.lookup.clear()
        async with asyncio.TaskGroup() as group:
            task = group.create_task(factory.prepare_auth_volume("worker"))
            await peer.looking_up.wait()
            with pytest.raises(UnresolvedAllocation):
                await factory.prepare_auth_volume("worker")
            task.cancel()
        peer.lookup.set()
        async with factory.open("worker") as runtime:
            assert await runtime.store.enrolled() is None
        details = await factory.prepare_auth_volume("worker")
        assert await factory.prepare_auth_volume("worker") == details
        with pytest.raises(UnresolvedAllocation):
            await factory.prepare_auth_volume("another")


async def test_disabled_profile_keeps_ordinary_provider_access_unmounted(
    tmp_path: Path,
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        disabled = worker_config(factory, PROFILE, PROVIDER, enabled=False)
        with pytest.raises(GrantDenied):
            await disabled.prepare_auth_volume("worker")
        async with disabled.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, expected = await grants.check_provider(sandbox, PROFILE)
            identity = await sandbox.allocate(volume)
            grant = await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE, expected)
            assert not peer.resources[identity.name].spec.template.HasField(
                "driver_config"
            )
            await cleanup(sandbox, 10, grants, grant)


@pytest.mark.parametrize("fault", ["lookup", "rejected detach", "lost detach"])
async def test_recover_interrupted_attach_after_transient_cleanup_failure(
    tmp_path: Path, fault: str
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, expected = await grants.check_provider(sandbox, PROFILE)
            identity = await sandbox.allocate(volume)
            peer.lost_attach = fault != "lookup"
            peer.fail_status = fault == "lookup"
            with pytest.raises(AioRpcError):
                await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE, expected)

        disabled = worker_config(factory)
        peer.lost_attach = peer.fail_status = False
        peer.fail_read = fault == "lookup"
        peer.reject_detach = fault == "rejected detach"
        peer.lost_detach = fault == "lost detach"
        with pytest.raises(UnresolvedAllocation):
            await disabled.reconcile("worker")
        assert peer.stopped.empty() and peer.deleted.empty()

        peer.reject_detach = peer.lost_detach = False
        await disabled.reconcile("worker")
        assert (
            peer.attached.qsize(),
            peer.detached.qsize(),
            peer.stopped.get_nowait(),
            peer.deleted.get_nowait(),
            peer.executions,
            peer.resources,
        ) == (1, 1, identity.name, identity.name, 0, {})


async def test_cleanup_replays_lost_detach_before_containment(tmp_path: Path) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, expected = await grants.check_provider(sandbox, PROFILE)
            identity = await sandbox.allocate(volume)
            grant = await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE, expected)
            peer.lost_detach = True
            with pytest.raises(UnresolvedAllocation):
                await cleanup(sandbox, 10, grants, grant)
            assert peer.stopped.empty() and peer.deleted.empty()
        peer.lost_detach = False
        await worker_config(factory).reconcile("worker")
        assert (
            peer.detached.qsize(),
            peer.stopped.get_nowait(),
            peer.deleted.get_nowait(),
        ) == (1, identity.name, identity.name)


async def test_credential_snapshot_conflict_blocks_attach_and_reuse(
    tmp_path: Path,
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, expected = await grants.check_provider(sandbox, PROFILE)
            identity = await sandbox.allocate(volume)
            peer.omit_next_mount = True
            with pytest.raises(UnresolvedAllocation):
                await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE, expected)
            with pytest.raises(UnresolvedAllocation):
                await cleanup(sandbox, 10, grants)
            assert peer.attached.empty() and peer.stopped.get_nowait() == identity.name
        with pytest.raises(UnresolvedAllocation):
            await worker_config(factory).reconcile("worker")
        assert peer.deleted.empty()


async def test_cleanup_retries_failed_quarantine_write(tmp_path: Path) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, _ = await grants.check_provider(sandbox, PROFILE)
            identity = await sandbox.allocate(volume)
            await sandbox.stop()
            await sandbox.release()
            peer.lose_delete = True
            stale = peer.resources[identity.name]
            with pytest.raises(AioRpcError):
                await sandbox.destroy()
            # One stale read after the lost reply, then confirmed absence.
            peer.resources[identity.name] = stale
            peer.omit_next_mount = True
            with (
                interrupt_commit(runtime.store.engine, rollback=True),
                pytest.raises(JournalUnavailable),
            ):
                await sandbox.verify()
            del peer.resources[identity.name]
            with pytest.raises(UnresolvedAllocation):
                await cleanup(sandbox, 10, grants)
        with pytest.raises(UnresolvedAllocation):
            await worker_config(factory).reconcile("worker")
        async with factory.open("worker") as runtime:
            assert await runtime.store.pending() == [sandbox.allocation]


async def test_conflicting_stop_blocks_detach_replay_after_restart(
    tmp_path: Path,
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, expected = await grants.check_provider(sandbox, PROFILE)
            await sandbox.allocate(volume)
            grant = await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE, expected)
            peer.reject_detach = True
            peer.conflict = "stop"
            with pytest.raises(UnresolvedAllocation):
                await cleanup(sandbox, 10, grants, grant)
        peer.reject_detach = False
        peer.conflict = None
        with pytest.raises(UnresolvedAllocation):
            await worker_config(factory).reconcile("worker")
        assert (peer.stopped.qsize(), peer.detached.qsize(), peer.deleted.qsize()) == (
            1,
            0,
            0,
        )


async def test_snapshot_identity_conflict_blocks_cleanup_after_matching_read(
    tmp_path: Path,
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, expected = await grants.check_provider(sandbox, PROFILE)
            identity = await sandbox.allocate(volume)
            remote = peer.resources[identity.name]
            remote.metadata.id = str(uuid4())
            peer.omit_next_mount = True
            with pytest.raises(CredentialError):
                await grants.attach(sandbox, uuid4(), PROFILE, DEADLINE, expected)
            remote.metadata.id = identity.id
            with pytest.raises(UnresolvedAllocation):
                await cleanup(sandbox, 10, grants)
        with pytest.raises(UnresolvedAllocation):
            await worker_config(factory).reconcile("worker")
        assert (peer.attached.qsize(), peer.stopped.qsize(), peer.deleted.qsize()) == (
            0,
            0,
            0,
        )
