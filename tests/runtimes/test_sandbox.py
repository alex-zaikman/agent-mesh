"""Prove restart ownership without using a live grant or sidecar."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pytest
from grpc import StatusCode
from grpc.aio import AioRpcError
from hypothesis import given, settings
from hypothesis import strategies as st

from agentmesh.runtimes.sandbox import AllocationMode, AllocationResult
from agentmesh.sidecar.sandbox import cleanup
from agentmesh.spawner import UnresolvedAllocation
from tests.toolkit.grants import PROFILE, PROVIDER
from tests.toolkit.openshellpeer import Failure
from tests.toolkit.sandboxes import alter_mount, compute, worker_config


class TestSandboxRecovery:
    async def test_recover_lost_create_without_touching_successor(
        self, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            peer.lose_create = True
            async with factory.open("worker") as runtime:
                with pytest.raises(AioRpcError):
                    await runtime.new(uuid4()).allocate()
            original = await peer.created.get()
            await factory.reconcile("worker")
            peer.lose_create = False
            async with factory.open("worker") as runtime:
                successor = await runtime.new(uuid4()).allocate()
                assert (
                    await peer.deleted.get(),
                    list(peer.resources),
                    peer.executions,
                ) == (original, [successor.name], 0)
            await factory.reconcile("worker")
            await factory.reconcile("worker")
            assert peer.deleted.qsize() == 1

    async def test_delete_requires_release_and_lost_response_recovers(
        self, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            async with factory.open("worker") as runtime:
                sandbox = runtime.new(uuid4())
                identity = await sandbox.allocate()
                await sandbox.stop()
                with pytest.raises(UnresolvedAllocation):
                    await sandbox.destroy()
                assert list(peer.resources) == [identity.name]
                await sandbox.release()
                peer.lose_delete = True
                with pytest.raises(AioRpcError):
                    await sandbox.destroy()
            await factory.reconcile("worker")
            assert peer.deleted.qsize() == 1

    async def test_refuse_different_identity_scope_or_owner(
        self, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            async with factory.open("worker") as runtime:
                original = await runtime.new(uuid4()).allocate()
                with pytest.raises(UnresolvedAllocation):
                    await factory.reconcile("worker")
            with pytest.raises(UnresolvedAllocation):
                await factory.reconcile("other")
            peer.resources[original.name].metadata.id = str(uuid4())
            with pytest.raises(UnresolvedAllocation):
                await factory.reconcile("worker")
            assert (peer.stopped.qsize(), peer.deleted.qsize()) == (0, 0)

    @pytest.mark.parametrize(
        ("section", "field"),
        [
            ("status", "main_process_instance_id"),
            ("spec", "provider_attachment_epoch"),
        ],
    )
    async def test_release_cannot_transfer_to_changed_compute(
        self, tmp_path: Path, section: str, field: str
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            async with factory.open("worker") as runtime:
                handle = runtime.new(uuid4())
                original = await handle.allocate()
                await handle.stop()
                await handle.release()
            remote = peer.resources[original.name]
            setattr(getattr(remote, section), field, str(uuid4()))
            with pytest.raises(UnresolvedAllocation):
                await factory.reconcile("worker")
            assert list(peer.resources) == [original.name]
            assert peer.deleted.empty()

    @pytest.mark.parametrize(("operation", "deletes"), [("stop", 0), ("delete", 1)])
    async def test_conflicting_mutation_reply_blocks_recovery(
        self, tmp_path: Path, operation: str, deletes: int
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            async with factory.open("worker") as runtime:
                sandbox = runtime.new(uuid4())
                await sandbox.allocate()
                peer.conflict = operation
                with pytest.raises(UnresolvedAllocation):
                    await cleanup(sandbox, 5)
            peer.conflict = None
            with pytest.raises(UnresolvedAllocation):
                await factory.reconcile("worker")
            assert (peer.stopped.qsize(), peer.deleted.qsize()) == (1, deletes)

    async def test_field_rejection_keeps_next_attempt_available(
        self, tmp_path: Path
    ) -> None:
        async with (
            compute(tmp_path) as (peer, factory),
            factory.open("worker") as runtime,
        ):
            peer.reject = Failure(
                StatusCode.INVALID_ARGUMENT,
                "INVALID_ARGUMENT",
                field="spec.template.image",
            )
            failed = runtime.new(uuid4())
            with pytest.raises(AioRpcError):
                await failed.allocate()
            await cleanup(failed, 5)
            peer.reject = None
            next_turn = runtime.new(uuid4())
            identity = await next_turn.allocate()
            await cleanup(next_turn, 5)
            assert (failed.allocation.result, await peer.deleted.get()) == (
                AllocationResult.NOT_CREATED,
                identity.name,
            )

    async def test_unproven_create_failure_and_absence_block_replacement(
        self, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            async with factory.open("worker") as runtime:
                peer.reject = Failure(StatusCode.INVALID_ARGUMENT, "INVALID_ARGUMENT")
                failed = runtime.new(uuid4())
                with pytest.raises(AioRpcError):
                    await failed.allocate()
                with pytest.raises(UnresolvedAllocation):
                    await cleanup(failed, 5)
            with pytest.raises(UnresolvedAllocation):
                await factory.reconcile("worker")
            assert peer.deleted.qsize() == 0

    @settings(max_examples=8, deadline=None)
    @given(
        st.lists(
            st.integers(min_value=0, max_value=3),
            min_size=1,
            max_size=5,
        )
    )
    async def test_restart_after_each_cut_removes_only_owned_resources(
        self, cuts: list[int]
    ) -> None:
        with TemporaryDirectory() as directory:
            async with compute(Path(directory)) as (peer, factory):
                names = []
                for cut in cuts:
                    async with factory.open("worker") as runtime:
                        handle = runtime.new(uuid4())
                        identity = await handle.allocate()
                        names.append(identity.name)
                        for action in (handle.stop, handle.release, handle.destroy)[
                            :cut
                        ]:
                            await action()
                    await factory.reconcile("worker")
                    await factory.reconcile("worker")
                assert [await peer.deleted.get() for _ in names] == names
                assert len(set(names)) == len(names)


async def test_mount_disagreement_after_delete_survives_absence(tmp_path: Path) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, _ = await grants.check_provider(sandbox, PROFILE)
            identity = await sandbox.allocate(volume)
            peer.conflict = "late mount"
            with pytest.raises(UnresolvedAllocation):
                await cleanup(sandbox, 10, grants)
            assert sandbox.allocation.delete_request and not sandbox.allocation.result
        del peer.resources[identity.name]
        with pytest.raises(UnresolvedAllocation):
            await worker_config(factory).reconcile("worker")
        async with factory.open("worker") as runtime:
            assert await runtime.store.pending() == [sandbox.allocation]


async def test_create_mount_conflict_survives_matching_lookup(tmp_path: Path) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, _ = await grants.check_provider(sandbox, PROFILE)
            peer.omit_next_mount = True
            with pytest.raises(UnresolvedAllocation):
                await sandbox.allocate(volume)
            with pytest.raises(UnresolvedAllocation):
                await cleanup(sandbox, 10, grants)
        with pytest.raises(UnresolvedAllocation):
            await worker_config(factory).reconcile("worker")
        assert (peer.stopped.get_nowait(), peer.deleted.qsize(), peer.executions) == (
            peer.created.get_nowait(),
            0,
            0,
        )


@pytest.mark.parametrize(
    "fault", ["extra", "source", "target", "type", "read_only", "subpath", "missing"]
)
async def test_mount_changes_block_admission_but_allow_stop(
    tmp_path: Path, fault: str
) -> None:
    async with compute(
        tmp_path, profiles={PROFILE: PROVIDER}, auth_profile=PROFILE
    ) as (peer, factory):
        await factory.prepare_auth_volume("worker")
        async with factory.managed("worker") as (runtime, grants):
            sandbox = runtime.new(uuid4(), AllocationMode.PROFILED)
            volume, _ = await grants.check_provider(sandbox, PROFILE)
            identity = await sandbox.allocate(volume)
            alter_mount(peer.resources[identity.name], fault)
            with pytest.raises(UnresolvedAllocation):
                await sandbox.verify()
            with pytest.raises(UnresolvedAllocation):
                await cleanup(sandbox, 10, grants)
            assert (
                peer.stopped.get_nowait(),
                peer.deleted.qsize(),
                peer.executions,
            ) == (identity.name, 0, 0)
