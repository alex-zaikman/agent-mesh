"""Reconcile pending operations in the original workspace across ledger pages."""

from __future__ import annotations

import asyncio
from pathlib import Path
from time import time
from uuid import uuid4

import pytest

from tachles.bridge.client import connect
from tachles.bridge.errors import RemoteFailure
from tachles.contract.approval import Proposal, Verdict
from tachles.contract.remote import Effect, Outcome
from tachles.database.evidence import PAGE_SIZE, Address
from tachles.spawner import Kind, serve_worker
from tachles.steering.chat import Update
from tests.toolkit.chat import Workforce, arguments, card
from tests.toolkit.hub import (
    PEER,
    ROUTE,
    hub,
    interrupted,
    previous_workspace,
    remote_team,
)
from tests.toolkit.journal import lost_ack


class TestRemoteRecovery:
    async def test_approval_waits_for_task_recovery(self, tmp_path: Path) -> None:
        async with remote_team(tmp_path) as team, asyncio.TaskGroup() as calls:
            _, parent = await team.start()
            worker = team.staff["peer"]
            await team.manager.client.delegate("peer", "check", parent=parent)
            wake = await worker.messages.get()
            proposal = Proposal(
                **arguments(wake), action="read", target="build", reason="review"
            )
            pending = calls.create_task(worker.client.request_approval(proposal))
            click = await card(team.chat, True)
            owner = team.host.team.tasks
            with lost_ack(owner, offline=True):
                with pytest.raises(RemoteFailure):
                    await team.manager.client.delegate("peer", "sibling", parent=parent)
                assert team.host.approvals.decide(click)
                assert (await pending).result == Verdict.UNAVAILABLE
            await owner.prune()
            await worker.reply(wake, Kind.RESULT, "checked")
            worker.release.set()
            assert (await team.manager.messages.get()).in_reply_to == wake.message_id

    async def test_earlier_workspace_does_not_hide_or_redirect_current_evidence(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        async with (
            asyncio.timeout(20),
            hub(tmp_path) as (a, b),
            asyncio.TaskGroup() as group,
            team.configured(team.chat, "owner", local=False) as host,
        ):
            owner, worker, identity = await interrupted(a, b)
            await previous_workspace(owner, identity, PAGE_SIZE)
            evidence = Outcome(evidence=identity, received=True, effect=Effect.CREATED)
            await worker.observe(evidence)
            group.create_task(serve_worker(b, "owner", ROUTE, team.staff["peer"].start))
            await host.team.attach_remote(a, "owner", PEER, ROUTE)
            assert (await owner.read(identity))[0].outcome == evidence
            await team.post(
                "old",
                Update(
                    f"{identity.operation} · Decision approved. Worker receipt confirmed. File effect created."
                ),
            )
            assert team.chat.posts.empty()

    async def test_unscoped_channel_keeps_messaging_without_consent(
        self, tmp_path: Path
    ) -> None:
        async with remote_team(tmp_path) as team:
            team.chat.workspace = ""
            _, parent = await team.start()
            worker = team.staff["peer"]
            await team.manager.client.delegate("peer", "check", parent=parent)
            wake = await worker.messages.get()
            proposal = Proposal(
                **arguments(wake), action="read", target="build", reason="review"
            )
            assert (
                await worker.client.request_approval(proposal)
            ).result == Verdict.UNAVAILABLE
            assert team.chat.posts.empty()
            await worker.reply(wake, Kind.RESULT, "checked")
            worker.release.set()
            assert (await team.manager.messages.get()).in_reply_to == wake.message_id

    async def test_workspace_change_invalidates_pending_click(
        self, tmp_path: Path
    ) -> None:
        async with remote_team(tmp_path) as team, asyncio.TaskGroup() as calls:
            _, parent = await team.start()
            worker = team.staff["peer"]
            await team.manager.client.delegate("peer", "check", parent=parent)
            wake = await worker.messages.get()
            proposal = Proposal(
                **arguments(wake), action="read", target="build", reason="review"
            )
            pending = calls.create_task(worker.client.request_approval(proposal))
            click = await card(team.chat, True)
            team.chat.workspace = "another"
            assert not team.host.approvals.decide(click)
            team.host.approvals.expire_invalid()
            assert (await pending).result == Verdict.UNAVAILABLE

    async def test_cancelled_post_retries_only_in_original_workspace(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        async with (
            asyncio.timeout(20),
            hub(tmp_path) as (a, b),
            asyncio.TaskGroup() as group,
            team.configured(team.chat, "owner", local=False) as host,
        ):
            owner, _, identity = await interrupted(a, b)
            team.chat.workspace = "other"
            group.create_task(serve_worker(b, "owner", ROUTE, team.staff["peer"].start))
            await host.team.attach_remote(a, "owner", PEER, ROUTE)
            assert team.chat.posts.empty()
            team.chat.workspace = "local"
            team.chat.confirm.clear()
            retry = group.create_task(host.team.reconcile_remote())
            thread, status, _ = await team.chat.posts.get()
            assert thread == "old"
            retry.cancel()
            await asyncio.gather(retry, return_exceptions=True)
            assert [str(e) for e in host.team.reporting_failures] == [
                str(identity.operation)
            ]
            assert (await owner.read(identity))[0].reported is None
            team.chat.confirm.set()
            await host.team.reconcile_remote()
            await team.post("old", status)
            assert not host.team.reporting_failures
            assert (await owner.read(identity))[0].reported

    async def test_effect_and_receipt_are_independent_and_cannot_override_denial(
        self, tmp_path: Path
    ) -> None:
        async with hub(tmp_path) as (a, b):
            owner, _, identity = await interrupted(a, b)
            created = Outcome(evidence=identity, received=False, effect=Effect.CREATED)
            assert await owner.observe(created)
            assert await owner.observe(
                Outcome(evidence=identity, received=True, effect=Effect.UNKNOWN)
            )
            assert (await owner.read(identity))[0].outcome == created.model_copy(
                update={"received": True}
            )
            denied = identity.model_copy(update={"operation": uuid4()})
            await owner.claim(
                denied,
                time() + 60,
                Verdict.DENIED,
                True,
                "digest",
                Address("owner", "local", "old", "card"),
            )
            assert not await owner.observe(
                created.model_copy(update={"evidence": denied})
            )
            assert (await owner.read(denied))[0].outcome.effect is None

    async def test_storage_loss_during_decision_refuses_consent(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        worker = team.staff["peer"]
        worker.release.clear()
        async with (
            asyncio.timeout(20),
            hub(tmp_path) as (a, b),
            asyncio.TaskGroup() as services,
            team.configured(team.chat, "owner", local=False) as host,
        ):
            services.create_task(serve_worker(b, "owner", ROUTE, worker.start))
            await host.team.attach_remote(a, "owner", PEER, ROUTE)
            async with asyncio.TaskGroup() as jobs:
                jobs.create_task(host.run())
                thread, parent = await team.start()
                await team.manager.client.delegate("peer", "check", parent=parent)
                wake = await worker.messages.get()
                proposal = Proposal(
                    **arguments(wake), action="read", target="build", reason="review"
                )
                pending = jobs.create_task(worker.client.request_approval(proposal))
                choice = await card(team.chat, True)
                assert a.state_dir
                offline = a.state_dir.rename(tmp_path / "offline")
                try:
                    assert host.approvals.decide(choice)
                    assert (await pending).result == Verdict.UNAVAILABLE
                    await team.post(
                        thread,
                        Update(
                            f"{proposal.operation_id} · Decision storage failed. Consent unavailable."
                        ),
                    )
                    (failure,) = host.team.reporting_failures
                    assert failure.operation == proposal.operation_id
                finally:
                    offline.rename(a.state_dir)
                    team.chat.incoming.put_nowait(None)

    async def test_original_deadline_bounds_a_pending_status_post(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        async with (
            asyncio.timeout(20),
            hub(tmp_path) as (a, b),
            asyncio.TaskGroup() as group,
            team.configured(team.chat, "owner", local=False) as host,
        ):
            owner, _, earlier = await interrupted(a, b)
            group.create_task(serve_worker(b, "owner", ROUTE, team.staff["peer"].start))
            await host.team.attach_remote(a, "owner", PEER, ROUTE)
            await team.chat.posts.get()
            identity = earlier.model_copy(update={"operation": uuid4()})
            await owner.claim(
                identity,
                time() + 1,
                Verdict.DENIED,
                True,
                "digest",
                Address("owner", "local", "old", "card"),
            )
            team.chat.confirm.clear()
            await host.team.reconcile_remote(identity.assignment.task)
            (failure,) = host.team.reporting_failures
            assert failure.operation == identity.operation
            assert not await owner.read(identity)
            assert (await team.chat.posts.get())[0] == "old"
            team.chat.confirm.set()
            await host.team.reconcile_remote()
            assert team.chat.posts.empty()

    async def test_independent_failed_posts_retry_when_owner_returns(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        async with (
            asyncio.timeout(20),
            hub(tmp_path) as (a, b),
            asyncio.TaskGroup() as group,
            team.configured(team.chat, "owner", local=False) as host,
        ):
            owner, _, first = await interrupted(a, b)
            second = first.model_copy(
                update={
                    "assignment": first.assignment.model_copy(update={"task": uuid4()}),
                    "operation": uuid4(),
                }
            )
            await owner.claim(
                second,
                time() + 60,
                Verdict.DENIED,
                False,
                "digest",
                Address("owner", "local", "second", "card"),
            )
            team.chat.unreachable.update({"old", "second"})
            group.create_task(serve_worker(b, "owner", ROUTE, team.staff["peer"].start))
            await host.team.attach_remote(a, "owner", PEER, ROUTE)
            assert {f.operation for f in host.team.reporting_failures} == {
                first.operation,
                second.operation,
            }
            team.chat.unreachable.remove("second")
            await host.team.reconcile_remote(second.assignment.task)
            assert (await team.chat.posts.get())[0] == "second"
            assert [f.operation for f in host.team.reporting_failures] == [
                first.operation
            ]
            team.chat.unreachable.clear()
            group.create_task(host.run())
            team.chat.send("new task")
            assert (await team.chat.posts.get())[0] == "old"
            await team.manager.messages.get()
            assert not host.team.reporting_failures
            team.chat.incoming.put_nowait(None)

    async def test_caller_exit_after_verdict_preserves_receipt(
        self, tmp_path: Path
    ) -> None:
        async with remote_team(tmp_path) as team:
            thread, parent = await team.start()
            worker = team.staff["peer"]
            await team.manager.client.delegate("peer", "check", parent=parent)
            wake = await worker.messages.get()
            proposal = Proposal(
                **arguments(wake), action="read", target="build", reason="review"
            )
            async with connect(worker.path) as client, asyncio.TaskGroup() as calls:
                pending = calls.create_task(client.request_approval(proposal))
                assert team.host.approvals.decide(await card(team.chat, True))
                assert (await pending).result == Verdict.APPROVED
            worker.release.set()
            await team.post(
                thread,
                Update(
                    f"{proposal.operation_id} · Decision approved. Worker receipt confirmed."
                ),
            )
