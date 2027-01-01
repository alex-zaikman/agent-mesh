"""Recovery must never confuse launch intent with proof of exit."""

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest

from tachles.contract.relay import PROVIDER_VSOCK_PORT, VSOCK_PORT
from tachles.database.allocations import open_allocations
from tachles.runtimes.microvm import MicroVMRuntime
from tachles.runtimes.sandbox import (
    AllocationMode,
    AllocationResult,
    SandboxError,
    Scope,
    UnresolvedAllocation,
)
from tachles.runtimes.vfkit import Assets
from tachles.runtimes.vm_owner import Outcome
from tachles.sidecar.sandbox import finish_attempt, recover
from tachles.spawner.microvm import MicroVM
from tests.toolkit.clock import loop_clock
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.vm.assets import stage
from tests.toolkit.vm.recovery import interrupted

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


@pytest.mark.parametrize(
    ("evidence", "timeout"),
    [
        (None, 0),
        (Outcome.EXITED.receipt("wrong"), 2),
        (Outcome.ABSENT.receipt("wrong"), 2),
    ],
)
async def test_missing_or_wrong_receipt_quarantines(runtime, evidence, timeout):
    vm = await interrupted(runtime, evidence=evidence)
    with pytest.raises(UnresolvedAllocation):
        await recover(runtime, timeout)
    [pending] = await runtime.store.pending()
    assert pending.unresolved and not pending.stopped and not pending.released
    assert vm.job.directory.exists()
    vm.job.receipt.write_text(Outcome.EXITED.receipt(vm.job.attempt))
    await recover(runtime, 2)
    assert not vm.job.directory.exists()
    assert not await runtime.store.pending()


@pytest.mark.parametrize(
    "state",
    [
        pytest.param({"launched": False}, id="reserved"),
        pytest.param({"evidence": Outcome.EXITED}, id="exited"),
        pytest.param({"stopped": True}, id="stopped"),
        pytest.param({"stopped": True, "released": True}, id="released"),
        pytest.param(
            {"stopped": True, "released": True, "removed": True}, id="removed"
        ),
    ],
)
async def test_recovery_only_removes_owned_attempt(runtime, state):
    vm = await interrupted(runtime, **state)
    peer = runtime.new(uuid4())
    peer.job.directory.mkdir()
    await recover(runtime, 2)
    await recover(runtime, 2)
    assert not vm.job.directory.exists() and peer.job.directory.exists()
    assert not await runtime.store.pending()


@pytest.mark.parametrize("name", [".env", "credentials", "service.pem"])
def test_workspace_rejects_private_files(tmp_path, name):
    source = tmp_path / "source"
    source.mkdir()
    (source / name).touch()
    with pytest.raises(ValueError):
        stage(source, tmp_path / "snapshot")


def test_workspace_rejects_links(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "link").symlink_to(tmp_path)
    with pytest.raises(ValueError):
        stage(source, tmp_path / "snapshot")


@pytest.mark.parametrize(
    ("receipt", "result"),
    [
        (Outcome.ABSENT, AllocationResult.NOT_CREATED),
        (Outcome.EXITED, AllocationResult.DELETED),
    ],
)
async def test_recovery_preserves_launch_outcome_after_release(
    runtime, receipt, result
):
    pending = await interrupted(runtime, evidence=receipt)
    await pending.stop()
    await pending.release()
    [resumed] = [item async for item in runtime.pending()]
    await resumed.destroy()
    assert resumed.allocation.result == result
    assert not resumed.job.receipt.exists()


@pytest.mark.parametrize(
    "incompatible",
    [{"sandbox_id": "different-attempt"}, {"mode": AllocationMode.PROFILED}],
)
async def test_recovery_preserves_incompatible_allocation(runtime, incompatible):
    vm = runtime.new(uuid4())
    row = vm.allocation.model_copy(
        update={"sandbox_id": vm.job.attempt, **incompatible}
    )
    await runtime.store.reserve(row)
    vm.job.directory.mkdir()
    evidence = Outcome.EXITED.receipt(vm.job.attempt)
    vm.job.receipt.write_text(evidence)

    with pytest.raises(UnresolvedAllocation):
        await recover(runtime, 2)

    assert await runtime.store.pending() == [row]
    assert vm.job.directory.exists()
    assert vm.job.receipt.read_text() == evidence


def test_provider_command_adds_a_second_vsock_and_no_nic(tmp_path: Path) -> None:
    assets = Assets(
        tmp_path / "vfkit",
        tmp_path / "kernel",
        tmp_path / "initrd",
        tmp_path / "disk",
        provider=True,
    )
    command = assets.command(
        tmp_path / "disk", tmp_path / "guest", tmp_path / "provider"
    )
    devices = [part for part in command if part.startswith(("usb-", "virtio-"))]
    assert devices == [
        f"usb-mass-storage,path={tmp_path / 'disk'},readonly",
        f"virtio-vsock,port={VSOCK_PORT},socketURL={tmp_path / 'guest'}",
        f"virtio-vsock,port={PROVIDER_VSOCK_PORT},socketURL={tmp_path / 'provider'}",
    ]


def test_provider_command_requires_the_provider_socket(tmp_path: Path) -> None:
    assets = Assets(
        tmp_path / "vfkit",
        tmp_path / "kernel",
        tmp_path / "initrd",
        tmp_path / "disk",
        provider=True,
    )
    with pytest.raises(SandboxError, match="missing provider socket"):
        assets.command(tmp_path / "disk", tmp_path / "guest")


def test_provider_keys_enable_the_provider_socket(tmp_path: Path) -> None:
    vm = MicroVM(
        state=tmp_path / "state",
        workspace=tmp_path / "disk",
        vfkit=tmp_path / "vfkit",
        kernel=tmp_path / "kernel",
        initrd=tmp_path / "initrd",
        argv=("/bin/app",),
        keys={"OPENAI_API_KEY": "scripted"},
    )
    assert vm.assets.provider is True
    assert vm.keys == {"OPENAI_API_KEY": "scripted"}


@pytest.mark.parametrize(
    ("fail_drain", "error"),
    [
        (
            lambda drain, clock: drain.set_exception(ConnectionResetError()),
            ConnectionResetError,
        ),
        (lambda drain, clock: clock.advance(HUNG_TEST_GUARD), TimeoutError),
    ],
)
async def test_proxy_drain_cannot_delay_deletion_or_undo_it(runtime, fail_drain, error):
    vm = await interrupted(runtime, evidence=Outcome.EXITED)
    loop = asyncio.get_running_loop()
    drain = loop.create_future()
    with loop_clock() as clock:
        finishing = asyncio.create_task(
            finish_attempt(vm, loop.time() + HUNG_TEST_GUARD, proxy_drain=drain)
        )
        try:
            async with asyncio.timeout(HUNG_TEST_GUARD):
                # The database commit can precede the VM observing its result.
                while vm.allocation.result is None and not finishing.done():
                    await asyncio.sleep(0)
                assert not await runtime.store.pending()
            assert not vm.job.directory.exists()
            assert not finishing.done()
            fail_drain(drain, clock)
            async with asyncio.timeout(HUNG_TEST_GUARD):
                with pytest.raises(error):
                    await finishing
        finally:
            finishing.cancel()
            await asyncio.gather(finishing, return_exceptions=True)
    assert vm.allocation.result == AllocationResult.DELETED
    assert not vm.allocation.unresolved


async def test_missing_receipt_and_proxy_failure_preserve_both_causes(runtime):
    vm = await interrupted(runtime)
    loop = asyncio.get_running_loop()
    drain = loop.create_future()
    drain.set_exception(ConnectionResetError())
    with pytest.raises(UnresolvedAllocation) as failed:
        await finish_attempt(vm, loop.time(), proxy_drain=drain)
    causes = failed.value.__cause__
    assert isinstance(causes, BaseExceptionGroup)
    assert causes.subgroup(ConnectionResetError)
    assert causes.subgroup(UnresolvedAllocation)
    [pending] = await runtime.store.pending()
    assert pending.unresolved and not pending.released and vm.job.directory.exists()
