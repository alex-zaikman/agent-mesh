"""Protect allocation recovery evidence from stale writes."""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest

from agentmesh.credentials.grants import AuthBinding
from agentmesh.database.allocations import enrollments, mounts, open_allocations
from agentmesh.database.tasks import JournalUnavailable
from agentmesh.runtimes.sandbox import (
    Allocation,
    AllocationMode,
    Scope,
    UnresolvedAllocation,
)
from tests.toolkit.databases import interrupt_commit
from tests.toolkit.grants import PROFILE, PROVIDER


class TestAllocationStore:
    async def test_stale_write_cannot_erase_attach_request(
        self, tmp_path: Path
    ) -> None:
        scope = Scope(gateway="gateway", workspace="workspace", agent="worker")
        original = Allocation(
            scope=scope, attempt=uuid4(), mode=AllocationMode.PROFILED
        )
        ready = original.model_copy(update={"sandbox_id": "sandbox"})
        linked = ready.model_copy(update={"attach_request": uuid4()})

        with open_allocations(tmp_path, scope) as store:
            await store.reserve(original)
            await store.replace(original, ready)
            await store.replace(ready, linked)
            with pytest.raises(UnresolvedAllocation):
                await store.replace(ready, ready.model_copy(update={"stopped": True}))

        with open_allocations(tmp_path, scope) as reopened:
            assert await reopened.pending() == [linked]

    def test_corrupt_store_blocks_replacement(self, tmp_path: Path) -> None:
        scope = Scope(gateway="gateway", workspace="workspace", agent="worker")
        with open_allocations(tmp_path, scope) as store:
            database = Path(store.engine.url.database)
        database.write_bytes(b"invalid database")
        with pytest.raises(UnresolvedAllocation), open_allocations(tmp_path, scope):
            pytest.fail("opened corrupt allocation store")

    async def test_reference_failure_rolls_back_reservation(
        self, tmp_path: Path
    ) -> None:
        scope = Scope(gateway="gateway", workspace="workspace", agent="worker")
        attempt = Allocation(
            scope=scope, attempt=uuid4(), mode=AllocationMode.PROFILED, volume=uuid4()
        )
        with open_allocations(tmp_path, scope) as store:
            with pytest.raises(JournalUnavailable):
                await store.reserve(attempt)
            assert await store.pending() == []
            saved = await store.enroll(AuthBinding(PROFILE, PROVIDER, "provider-id"))
            mounted = attempt.model_copy(update={"volume": saved.volume})
            await store.reserve(mounted)
            with pytest.raises(UnresolvedAllocation):
                await store.replace(mounted, attempt)
        with open_allocations(tmp_path, scope) as store:
            assert await store.pending() == [mounted]

    async def test_upgrade_preserves_unmounted_attempt(self, tmp_path: Path) -> None:
        scope = Scope(gateway="gateway", workspace="workspace", agent="worker")
        pending = Allocation(scope=scope, attempt=uuid4(), mode=AllocationMode.PROFILED)
        with open_allocations(tmp_path, scope) as store:
            await store.reserve(pending)
            mounts.drop(store.engine)
            enrollments.drop(store.engine)
        with open_allocations(tmp_path, scope) as store:
            assert await store.pending() == [pending]
            with pytest.raises(UnresolvedAllocation):
                await store.enroll(AuthBinding(PROFILE, PROVIDER, "provider-id"))

    async def test_failed_commit_and_lost_enrollment_reply(
        self, tmp_path: Path
    ) -> None:
        scope = Scope(gateway="gateway", workspace="workspace", agent="worker")
        binding = AuthBinding(PROFILE, PROVIDER, "provider-id")
        with open_allocations(tmp_path, scope) as store:
            with (
                interrupt_commit(store.engine, rollback=True),
                pytest.raises(JournalUnavailable),
            ):
                await store.enroll(binding)
            assert await store.enrolled() is None
            with (
                interrupt_commit(store.engine, rollback=False),
                pytest.raises(asyncio.CancelledError),
            ):
                await store.enroll(binding)
        with open_allocations(tmp_path, scope) as store:
            saved = await store.enrolled()
            assert saved and await store.enroll(binding) == saved
            attempt = Allocation(
                scope=scope,
                attempt=uuid4(),
                mode=AllocationMode.PROFILED,
                volume=saved.volume,
            )
            with (
                interrupt_commit(store.engine, rollback=False),
                pytest.raises(asyncio.CancelledError),
            ):
                await store.reserve(attempt)
        with open_allocations(tmp_path, scope) as store:
            assert await store.pending() == [attempt]
            with pytest.raises(UnresolvedAllocation):
                await store.reserve(attempt.model_copy(update={"attempt": uuid4()}))
