"""Recovery must never confuse launch intent with proof of exit."""

import asyncio
from uuid import uuid4

import pytest

from agentmesh.database.allocations import open_allocations
from agentmesh.runtimes.microvm import MicroVMRuntime
from agentmesh.runtimes.sandbox import (
    AllocationMode,
    AllocationResult,
    SandboxError,
    Scope,
    UnresolvedAllocation,
)
from agentmesh.runtimes.vfkit import Assets
from agentmesh.sidecar.sandbox import recover
from tests.toolkit.vm.assets import stage

SCOPE = Scope(gateway="test-host", workspace="test-image", agent="worker")


@pytest.fixture
def runtime(tmp_path):
    with open_allocations(tmp_path, SCOPE) as store:
        yield MicroVMRuntime(
            SCOPE, store, tmp_path, Assets(*[tmp_path] * 4), ("/bin/app",)
        )


async def test_cancelled_allocation_can_be_cleaned_up_without_restart(runtime):
    vm = runtime.new(uuid4())
    # Cancel at the first suspension of each write to the real allocation store.
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0):
            await vm.allocate()
    assert await runtime.store.pending() == [vm.allocation]

    await vm.stop()
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0):
            await vm.release()
    await vm.destroy()
    assert not await runtime.store.pending()


async def test_profile_rejected_without_allocation(runtime):
    with pytest.raises(SandboxError):
        runtime.new(uuid4(), AllocationMode.PROFILED)
    assert not await runtime.store.pending()


@pytest.mark.parametrize("evidence", [None, "wrong exited", "wrong absent"])
async def test_missing_or_wrong_receipt_quarantines(runtime, evidence):
    vm = runtime.new(uuid4())
    row = vm.allocation.model_copy(update={"sandbox_id": vm.job.attempt})
    await runtime.store.reserve(row)
    vm.job.directory.mkdir()
    if evidence:
        vm.job.receipt.write_text(evidence)
    with pytest.raises(UnresolvedAllocation):
        await recover(runtime, 0.1)
    [pending] = await runtime.store.pending()
    assert pending.unresolved and not pending.stopped and not pending.released
    assert vm.job.directory.exists()
    vm.job.receipt.write_text(f"{vm.job.attempt} exited")
    await recover(runtime, 2)
    assert not vm.job.directory.exists()
    assert not await runtime.store.pending()


@pytest.mark.parametrize(
    "stage_name", ["reserved", "exited", "stopped", "released", "removed"]
)
async def test_recovery_only_removes_owned_attempt(runtime, stage_name):
    vm = runtime.new(uuid4())
    peer = runtime.new(uuid4())
    peer.job.directory.mkdir()
    row = vm.allocation
    if stage_name != "reserved":
        row = row.model_copy(
            update={
                "sandbox_id": vm.job.attempt,
                "stopped": stage_name in ("stopped", "released", "removed"),
                "released": stage_name in ("released", "removed"),
            }
        )
    if stage_name == "exited":
        vm.job.receipt.write_text(f"{vm.job.attempt} exited")
    if stage_name != "removed":
        vm.job.directory.mkdir()
    await runtime.store.reserve(row)
    await recover(runtime, 2)
    await recover(runtime, 2)
    assert not vm.job.directory.exists() and peer.job.directory.exists()
    assert not await runtime.store.pending()


@pytest.mark.parametrize("name", [".env", "link", "credentials", "service.pem"])
def test_workspace_rejects_private_or_linked_files(tmp_path, name):
    source = tmp_path / "source"
    source.mkdir()
    path = source / name
    if name == "link":
        path.symlink_to(tmp_path)
    else:
        path.touch()
    with pytest.raises(ValueError):
        stage(source, tmp_path / "snapshot")


@pytest.mark.parametrize(
    ("receipt", "result"),
    [("absent", AllocationResult.NOT_CREATED), ("exited", AllocationResult.DELETED)],
)
async def test_recovery_preserves_launch_outcome_after_release(
    runtime, receipt, result
):
    vm = runtime.new(uuid4())
    row = vm.allocation.model_copy(update={"sandbox_id": vm.job.attempt})
    await runtime.store.reserve(row)
    vm.job.receipt.write_text(f"{vm.job.attempt} {receipt}")
    [pending] = [item async for item in runtime.pending()]
    await pending.stop()
    await pending.release()
    [resumed] = [item async for item in runtime.pending()]
    await resumed.destroy()
    assert resumed.allocation.result == result
    assert not vm.job.receipt.exists()
