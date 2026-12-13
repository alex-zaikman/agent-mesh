"""Verify fail-closed lifecycle transitions through a real sidecar and SQLite."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentmesh.bridge.client import connect
from agentmesh.database.tasks import JournalUnavailable
from agentmesh.spawner import Action
from tests.toolkit.clock import loop_clock
from tests.toolkit.conversations import refuse_journal_updates
from tests.toolkit.management import manager_wake
from tests.toolkit.processes import guard_process_test


@guard_process_test
async def test_failed_reservation_can_be_retried(tmp_path: Path) -> None:
    async with manager_wake(tmp_path) as manager:
        request = manager.request()
        with refuse_journal_updates(tmp_path):
            assert (
                await manager.client.manage(Action.SPAWN, request)
            ).result == "unconfirmed"
            assert await manager.roster() == []
        child = await manager.client.manage(Action.SPAWN, request)
        assert child.result == "ok"
        assert await manager.roster() == [child.launch_id]


@guard_process_test
async def test_failed_final_write_leaves_no_child_or_stale_binding(
    tmp_path: Path,
) -> None:
    async with manager_wake(tmp_path) as manager:
        request = manager.request()
        with refuse_journal_updates(tmp_path, phase="finished"):
            assert (
                await manager.client.manage(Action.SPAWN, request)
            ).result == "unconfirmed"
        assert (
            await manager.client.manage(Action.SPAWN, request)
        ).result == "unconfirmed"
        assert await manager.roster() == []
        child = await manager.client.manage(Action.SPAWN, manager.request())
        assert child.result == "ok"
        assert await manager.roster() == [child.launch_id]


@guard_process_test
async def test_failed_retirement_record_never_replays_replace(tmp_path: Path) -> None:
    async with manager_wake(tmp_path) as manager:
        child = await manager.client.manage(Action.SPAWN, manager.request())
        request = manager.mutation(Action.REPLACE, child)
        with refuse_journal_updates(tmp_path, phase="retired"):
            assert (
                await manager.client.manage(Action.REPLACE, request)
            ).result == "unconfirmed"
        assert (
            await manager.client.manage(Action.REPLACE, request)
        ).result == "unconfirmed"
        assert await manager.roster() == []
        other = await manager.client.manage(Action.SPAWN, manager.request("other"))
        assert await manager.roster() == [other.launch_id]


@guard_process_test
async def test_release_seals_even_during_storage_failure(tmp_path: Path) -> None:
    async with manager_wake(tmp_path) as manager:
        assert (
            await manager.client.manage(Action.SPAWN, manager.request())
        ).result == "ok"
        with refuse_journal_updates(tmp_path), pytest.raises(JournalUnavailable):
            await manager.team.release_children(manager.task_id)
        assert await manager.roster() == []
        assert (
            await manager.client.manage(Action.SPAWN, manager.request("other"))
        ).result == "denied"


@guard_process_test
async def test_disconnect_during_replacement_cannot_recreate_worker(
    tmp_path: Path,
) -> None:
    async with manager_wake(tmp_path) as manager:
        old = await manager.client.manage(Action.SPAWN, manager.request())
        request = manager.mutation(Action.REPLACE, old)
        manager.starting.clear()
        manager.ready.clear()
        async with connect(manager.path) as connection, asyncio.TaskGroup() as group:
            operation = group.create_task(connection.manage(Action.REPLACE, request))
            await manager.starting.wait()
            await connection.close()
        assert operation.result().result == "unconfirmed"
        assert await manager.roster() == []
        manager.ready.set()
        assert (
            await manager.client.manage(Action.REPLACE, request)
        ).result == "unconfirmed"
        assert await manager.roster() == []


@guard_process_test
async def test_concurrent_reservations_only_admit_one_child(tmp_path: Path) -> None:
    async with manager_wake(tmp_path) as manager, connect(manager.path) as peer:
        manager.ready.clear()
        async with asyncio.TaskGroup() as group:
            first = group.create_task(
                manager.client.manage(Action.SPAWN, manager.request())
            )
            await manager.starting.wait()
            second = group.create_task(
                peer.manage(Action.SPAWN, manager.request("other"))
            )
            manager.ready.set()
        assert (first.result().result, second.result().result) == ("ok", "denied")
        assert await manager.roster() == [first.result().launch_id]


@pytest.mark.parametrize("action", [Action.STOP, Action.REPLACE])
@guard_process_test
async def test_failed_outcome_after_retirement_never_targets_a_successor(
    tmp_path: Path, action: Action
) -> None:
    async with manager_wake(tmp_path) as manager:
        old = await manager.client.manage(Action.SPAWN, manager.request())
        request = manager.mutation(action, old)
        with refuse_journal_updates(tmp_path, phase="finished"):
            assert (
                await manager.client.manage(action, request)
            ).result == "unconfirmed"
        assert await manager.roster() == []
        assert (await manager.client.manage(action, request)).result == "unconfirmed"
        assert await manager.roster() == []


@guard_process_test
async def test_task_deadline_retires_children_while_journal_is_offline(
    tmp_path: Path,
) -> None:
    async with manager_wake(tmp_path, timeout=5) as manager:
        with loop_clock() as clock:
            assert (
                await manager.client.manage(Action.SPAWN, manager.request())
            ).result == "ok"
            with refuse_journal_updates(tmp_path):
                clock.advance(6)
                await manager.exited.wait()
                assert await manager.roster() == []


@guard_process_test
async def test_release_finishes_when_view_refresh_fails(tmp_path: Path) -> None:
    async with manager_wake(tmp_path, capacity=3) as manager:
        for name in ("worker", "other"):
            child = await manager.client.manage(Action.SPAWN, manager.request(name))
            assert child.result == "ok"
        manager.view.unlink()
        manager.view.mkdir()
        with pytest.raises(ExceptionGroup, match="view update failed"):
            await manager.team.release_children(manager.task_id)
        manager.view.rmdir()
        assert await manager.roster() == []
