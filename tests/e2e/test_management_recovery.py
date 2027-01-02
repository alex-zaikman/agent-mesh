"""Verify fail-closed lifecycle transitions through a real sidecar and SQLite."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from functools import partial
from pathlib import Path

import pytest

from tachles.bridge.client import connect
from tachles.database.tasks import JournalUnavailable, Kind
from tachles.sidecar.entries import Seal
from tachles.sidecar.tasks import Tasks, open_tasks
from tachles.spawner import Action, ManagementPolicy
from tests.toolkit.clock import loop_clock
from tests.toolkit.conversations import refuse_journal_updates
from tests.toolkit.journal import (
    cancel_at_commit,
    cancel_waiter,
    disk,
    hold_commit,
    lost_ack,
    miss_guards,
    read_task,
    reject_write,
)
from tests.toolkit.management import broken_view, manager_wake
from tests.toolkit.processes import guard_process_test


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("$.change.outcome.result", '"denied"'),
        ("$.change.outcome.name", '"other"'),
        ("$.facts[0]", Seal().model_dump_json()),
    ],
)
@guard_process_test
async def test_invalid_finish_cannot_restore_a_child_binding(
    tmp_path: Path, field: str, value: str
) -> None:
    async with manager_wake(tmp_path) as manager:
        child = await manager.client.manage(Action.SPAWN, manager.request())
        assert child.launch_id
    store = tmp_path / "store"
    with disk(store) as db:
        changed = db.execute(
            "UPDATE task_entries SET data=json_set(data,?,json(?)) WHERE kind=?",
            (field, value, Kind.FINISH),
        )
        assert changed.rowcount == 1
    with pytest.raises(JournalUnavailable):
        async with open_tasks(store):
            pytest.fail("restored an invalid launch")


@guard_process_test
async def test_second_spawn_cannot_overwrite_a_bound_name(tmp_path: Path) -> None:
    async with manager_wake(tmp_path, capacity=3) as manager:
        first = await manager.client.manage(Action.SPAWN, manager.request())
        denied = await manager.client.manage(Action.SPAWN, manager.request())
        assert denied.result == "denied"
        second = await manager.client.manage(Action.SPAWN, manager.request("other"))
        assert first.launch_id and second.launch_id
        assert read_task(manager.team.tasks, manager.task_id).bindings == {
            "worker": first.launch_id,
            "other": second.launch_id,
        }
    store = tmp_path / "store"
    with disk(store) as db:
        changed = db.execute(
            "UPDATE task_entries SET data=json_set(data,'$.change.outcome.name',?,"
            "'$.change.outcome.subject',?) WHERE kind=? "
            "AND json_extract(data,'$.change.outcome.name')=?",
            (first.name, first.subject, Kind.FINISH, second.name),
        )
        assert changed.rowcount == 1
    with pytest.raises(JournalUnavailable):
        async with open_tasks(store):
            pytest.fail("restored a second spawn over a bound name")


@guard_process_test
async def test_invalid_operation_cannot_restore_an_unfinished_charge(
    tmp_path: Path,
) -> None:
    async with manager_wake(tmp_path) as manager:
        with refuse_journal_updates(tmp_path, phase="finished"):
            result = await manager.client.manage(Action.SPAWN, manager.request())
            assert result.result == "unconfirmed"
    store = tmp_path / "store"
    with disk(store) as db:
        changed = db.execute(
            "UPDATE task_entries SET data=json_set(data,'$.change.key',"
            "json_extract(data,'$.change.record.actor') || ':garbage') WHERE kind=?",
            (Kind.RESERVE,),
        )
        assert changed.rowcount == 1
    with pytest.raises(JournalUnavailable):
        async with open_tasks(store):
            pytest.fail("restored an unreachable management reservation")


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
        with (
            broken_view(manager.view),
            pytest.raises(ExceptionGroup, match="view update failed"),
        ):
            await manager.team.release_children(manager.task_id)
        assert await manager.roster() == []


@pytest.mark.parametrize(
    ("view", "refresh_error"), [(nullcontext, False), (broken_view, True)]
)
@guard_process_test
async def test_release_cancellation_waits_for_seal_and_retirement(
    tmp_path: Path,
    view: Callable[[Path], AbstractContextManager[object]],
    refresh_error: bool,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with manager_wake(tmp_path) as manager:
        assert (
            await manager.client.manage(Action.SPAWN, manager.request())
        ).result == "ok"
        with (
            view(manager.view),
            refuse_journal_updates(tmp_path),
            pytest.raises(asyncio.CancelledError),
        ):
            await cancel_waiter(
                manager.team.tasks, manager.team.release_children(manager.task_id)
            )
        assert ("ExceptionGroup" in caplog.text) is refresh_error
        assert await manager.roster() == []
        assert (
            await manager.client.manage(Action.SPAWN, manager.request("other"))
        ).result == "denied"
        await manager.team.tasks.prune()
        assert read_task(manager.team.tasks, manager.task_id).sealed


@pytest.mark.parametrize(
    "fault",
    [
        pytest.param(partial(miss_guards, skip=1), id="conflict"),
        pytest.param(partial(lost_ack, number=2), id="lost_ack"),
    ],
)
@guard_process_test
async def test_manager_finish_commits_one_child_and_one_result(
    tmp_path: Path, fault: Callable[[Tasks], AbstractContextManager[None]]
) -> None:
    async with manager_wake(tmp_path) as manager:
        owner = manager.team.tasks
        request = manager.request()
        with fault(owner):
            result = await manager.client.manage(Action.SPAWN, request)
        assert result.result == "ok"
        assert await manager.client.manage(Action.SPAWN, request) == result
        assert len(manager.starts) == 1
        assert await manager.roster() == [result.launch_id]
        task = read_task(owner, manager.task_id)
        assert task.bindings == {"worker": result.launch_id}
        assert [record.outcome for record in task.mutations.values()] == [result]


@guard_process_test
async def test_uncertain_finish_never_promotes_without_a_caller(tmp_path: Path) -> None:
    async with manager_wake(tmp_path) as manager:
        owner = manager.team.tasks
        request = manager.request()
        with lost_ack(owner, number=2, offline=True):
            assert (
                await manager.client.manage(Action.SPAWN, request)
            ).result == "unconfirmed"
        assert await manager.roster() == []
        assert (
            await manager.client.manage(Action.SPAWN, request)
        ).result == "unconfirmed"
        assert not read_task(owner, manager.task_id).bindings
        assert (
            await manager.client.manage(Action.SPAWN, manager.request())
        ).result == "ok"


@guard_process_test
async def test_failed_promotion_hides_child_while_rollback_waits(
    tmp_path: Path,
) -> None:
    child = ManagementPolicy(actions=frozenset({Action.SPAWN}), max_children=1)
    async with manager_wake(tmp_path, child=child) as manager:
        request = manager.request()
        owner = manager.team.tasks
        async with (
            asyncio.TaskGroup() as group,
            hold_commit(owner, number=3) as rollback,
        ):
            with broken_view(manager.view):
                call = group.create_task(manager.client.manage(Action.SPAWN, request))
                await rollback.wait()
                assert [agent.name for agent in manager.team.members] == ["manager"]
                assert not owner.authorities["worker"].ready
                assert not owner._tasks[manager.task_id].bindings
                provisional = read_task(owner, manager.task_id)
                assert (
                    provisional.delegates["worker"] == provisional.delegates["manager"]
                )
                assert "worker" not in owner._tasks[manager.task_id].delegates
        assert call.result().result == "unconfirmed"
        assert await manager.roster() == []
        task = read_task(owner, manager.task_id)
        assert not task.bindings and "worker" not in task.delegates
        assert [record.phase for record in task.mutations.values()] == ["reserved"]


@guard_process_test
async def test_failed_promotion_and_rollback_leave_name_reusable(
    tmp_path: Path,
) -> None:
    async with manager_wake(tmp_path) as manager:
        request = manager.request()
        owner = manager.team.tasks
        with (
            broken_view(manager.view),
            reject_write(
                tmp_path / "store", "INSERT ON task_entries WHEN NEW.kind='reverse'"
            ),
        ):
            assert (
                await manager.client.manage(Action.SPAWN, request)
            ).result == "unconfirmed"
            provisional = read_task(owner, manager.task_id)
            launch = provisional.bindings[request.name]
            assert not owner.bound(manager.task_id, request.name, launch)
        assert await manager.roster() == []
        assert (
            await manager.client.manage(Action.SPAWN, request)
        ).result == "unconfirmed"
        recovered = read_task(owner, manager.task_id)
        assert not recovered.bindings
        (record,) = recovered.mutations.values()
        assert record.phase == "reserved" and record.outcome is None
        assert (
            await manager.client.manage(Action.SPAWN, manager.request())
        ).result == "ok"


@pytest.mark.parametrize("action", [Action.STOP, Action.REPLACE])
@guard_process_test
async def test_cancelled_physical_stop_keeps_retirement(
    tmp_path: Path, action: Action
) -> None:
    async with manager_wake(tmp_path) as manager:
        child = await manager.client.manage(Action.SPAWN, manager.request())
        request = manager.mutation(action, child)
        manager.stopped.clear()
        operation = asyncio.create_task(manager.operate(action, request))
        await manager.stopping.wait()
        operation.cancel()
        manager.stopped.set()
        with pytest.raises(asyncio.CancelledError):
            await operation
        assert len(manager.stops) == 1
        assert await manager.roster() == []
        assert (await manager.client.manage(action, request)).result == "unconfirmed"
        await manager.team.tasks.prune()
        task = read_task(manager.team.tasks, manager.task_id)
        assert [(m.target, m.phase) for m in task.mutations.values() if m.target] == [
            (child.launch_id, "retired")
        ]


@pytest.mark.parametrize("fail_stop", [False, True])
@guard_process_test
async def test_cancelled_spawn_finish_retires_worker_before_propagating(
    tmp_path: Path, fail_stop: bool
) -> None:
    async with manager_wake(tmp_path, fail_stop=fail_stop) as manager:
        request = manager.request()
        with pytest.raises(asyncio.CancelledError):
            await cancel_at_commit(
                manager.team.tasks, manager.operate(Action.SPAWN, request), number=2
            )
        assert manager.exited.is_set()
        assert await manager.roster() == []
        assert not read_task(manager.team.tasks, manager.task_id).bindings
        assert (
            await manager.client.manage(Action.SPAWN, request)
        ).result == "unconfirmed"


@guard_process_test
async def test_cancelled_finish_reverses_only_result(tmp_path: Path) -> None:
    async with manager_wake(tmp_path) as manager:
        child = await manager.client.manage(Action.SPAWN, manager.request())
        request = manager.mutation(Action.STOP, child)
        with pytest.raises(asyncio.CancelledError):
            await cancel_at_commit(
                manager.team.tasks, manager.operate(Action.STOP, request), number=2
            )
        assert await manager.roster() == []
        assert (
            await manager.client.manage(Action.STOP, request)
        ).result == "unconfirmed"
        task = read_task(manager.team.tasks, manager.task_id)
        assert [
            (r.target, r.phase, r.outcome) for r in task.mutations.values() if r.target
        ] == [(child.launch_id, "retired", None)]


@guard_process_test
async def test_failed_stop_does_not_claim_retirement(tmp_path: Path) -> None:
    async with manager_wake(tmp_path, fail_stop=True) as manager:
        child = await manager.client.manage(Action.SPAWN, manager.request())
        request = manager.mutation(Action.STOP, child)
        assert (
            await manager.client.manage(Action.STOP, request)
        ).result == "unconfirmed"
        task = read_task(manager.team.tasks, manager.task_id)
        assert [
            (r.target, r.phase, r.outcome) for r in task.mutations.values() if r.target
        ] == [(child.launch_id, "reserved", None)]
