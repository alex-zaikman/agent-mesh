"""Protect allocation recovery evidence from stale writes."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from agentmesh.database.allocations import open_allocations
from agentmesh.runtimes.sandbox import (
    Allocation,
    AllocationMode,
    Scope,
    UnresolvedAllocation,
)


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
