"""Check trusted admission and persistent provider recovery."""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest
from grpc.aio import AioRpcError

from agentmesh.contract.protocol import Reason, Received
from agentmesh.contract.sandbox import SandboxIdentity
from agentmesh.contract.spawn import SpawnContract
from agentmesh.credentials.grants import Grant, GrantDenied, TaskBinding
from agentmesh.runtimes.sandbox import AllocationMode, UnresolvedAllocation
from agentmesh.sidecar.sandbox import cleanup
from agentmesh.sidecar.tasks import Handoff, Preparation, open_tasks
from tests.toolkit.clock import loop_clock
from tests.toolkit.grants import DEADLINE, PROFILE, PROVIDER
from tests.toolkit.sandboxes import compute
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
