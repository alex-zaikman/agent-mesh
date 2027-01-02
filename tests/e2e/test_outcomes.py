"""Order owner decisions and silent turns on the same task subject."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from tachles import AskError, Team, ask
from tachles.broker.server import RunningServer
from tachles.bus.errors import StreamFull
from tachles.bus.history import grow
from tachles.contract import presets
from tachles.contract.conversation import Budget, Kind, Terminal
from tachles.contract.protocol import Delegation, Reason, Sent
from tachles.contract.spawn import SpawnContract
from tachles.contract.team import ManagementStatus
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.link import Settlement
from tachles.sidecar.notices import NO_REPLY, NoticeKind
from tachles.sidecar.retained import History, Unavailable
from tachles.sidecar.state import Duplicate, Reserved
from tachles.steering.chat import Update
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.chat import Workforce, hire
from tests.toolkit.clock import EpochClock
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    assert_refused,
    incoming,
    opening,
    reply,
)
from tests.toolkit.handlers import Hold
from tests.toolkit.history import (
    HISTORY_BYTES,
    agent_link,
    before_receipt,
    delayed_lookup,
    fill_history,
    gated_guard,
    guards,
    hold_receipt,
    retained_team,
    transfer,
    wait_for_history,
)
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream


class TestOutcomes:
    @pytest.mark.parametrize("silent", [False, True])
    async def test_team_releases_owner_after_tightly_budgeted_review(
        self, jetstream: OpenJetStream, tmp_path: Path, silent: bool
    ) -> None:
        team = Team("review")
        starts = []

        @team.entry
        @team.agent(peers=["reviewer"])
        async def lead(text: str) -> str:
            starts.append("lead")
            return await ask("reviewer", text)

        @team.agent(peers=["lead"])
        async def reviewer(text: str) -> str | None:
            starts.append("reviewer")
            return None if silent else f"ok {text}"

        async with (
            guards(jetstream) as (host, reader),
            retained_team(team, host, tmp_path),
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            seen = []
            host._on_message = lambda name, delivery: seen.append(delivery)
            if silent:
                with pytest.raises(AskError, match=NO_REPLY):
                    await team.ask("check", budget=Budget(turns=2))
            else:
                assert await team.ask("check", budget=Budget(turns=2)) == "ok check"
            assert starts == ["lead", "reviewer"]
            task = (await reader.history.lookup(seen[0].task_id)).task
            if silent:
                assert task.unanswered[seen[1].conversation_id, seen[1].id] == NO_REPLY
            else:
                assert task.turn_usage == (4, 2)
                assert task.outcome == Terminal.COMPLETED
                assert task.result == seen[-1].id
            assert not host.waiters

    async def test_completion_cancellation_and_expiry_have_one_winner(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream, 3) as (host, peer, fast):
            root = await transfer(host, peer, opening(), SOURCE, WORKER)
            result = await transfer(
                peer, host, reply(root, Kind.RESULT), WORKER, SOURCE, wake=False
            )
            key = root.task_id
            fast.clock.advance(host.remaining(key))
            choices = [Terminal.COMPLETED, Terminal.CANCELLED, Terminal.EXPIRED]
            wins = await asyncio.gather(
                host.finish(key, choices[0], result.id),
                peer.finish(key, choices[1]),
                fast.finish(key, choices[2]),
            )
            assert sum(wins) == 1
            replay = (await History(host.history.stream).lookup(key)).task
            assert replay.outcome == choices[wins.index(True)]
            assert not await host.finish(key, Terminal.CANCELLED)

    @pytest.mark.parametrize("turns", [2, 3])
    async def test_manager_drains_owner_result_after_turn_notice(
        self, jetstream: OpenJetStream, tmp_path: Path, turns: int
    ) -> None:
        async with guards(jetstream) as (host, reader):
            team = Workforce(tmp_path, turns=turns, guard=host)
            async with team.run():
                thread, parent = await team.start()
                if turns == 3:
                    await team.manager.client.delegate("peer", "review", parent=parent)
                    await team.staff["peer"].messages.get()
                team.chat.send("change", thread)
                await team.post(
                    thread,
                    Update(
                        "Direction not applied (turns)."
                        if turns == 3
                        else "No available reply. Direction not applied."
                    ),
                )
                await team.manager.reply(parent, Kind.RESULT, "done")
                await team.post(thread, Update("done"))
                task = (await reader.history.lookup(parent.task_id)).task
                assert task.outcome == Terminal.COMPLETED
                assert task.turn_usage == (turns + 1, turns)
                assert team.chat.posts.empty()

    async def test_uncertain_turn_only_runs_again_after_confirmed_interruption(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            sent = await host.reserve(opening(), SOURCE, lambda: True)
            item = incoming(sent.envelope)
            link = agent_link(worker, WORKER)
            link.reply_required = True
            assert link.offer(item)
            wake = await link.claim(lambda: True, wake=True)
            assert wake
            with pytest.raises(Unavailable):
                await host.admit(
                    incoming(sent.envelope, 2), WORKER, lambda: True, wake=True
                )
            await link.interrupted(wake)
            with link.track(incoming(sent.envelope, 2)) as ack:
                second = await link.claim(lambda: True, wake=True)
                assert second.delivery_attempt == 2
                stream = host.history.stream
                await fill_history(stream)
                with pytest.raises(StreamFull):
                    await worker.unanswered(WORKER.name, second)
                notices = []
                async with asyncio.TaskGroup() as group:
                    settling = group.create_task(link.complete(second, notices.append))
                    with pytest.raises(StreamFull):
                        await host.seal(wake.task_id)
                    assert not ack.done() and not notices
                    local = await host.reserve(
                        reply(wake, Kind.RESULT),
                        WORKER,
                        lambda: True,
                        attempt=second.delivery_attempt,
                    )
                    assert_refused(local.receipt, Reason.PERMISSION)
                    assert not (await worker.history.lookup(wake.task_id)).task.sealed
                    await grow(stream, HISTORY_BYTES)
                assert settling.result() == ack.result() == Settlement.ACK
                assert [notice.reason for notice in notices] == [NO_REPLY]
            assert (
                await worker.admit(
                    incoming(sent.envelope, 3), WORKER, lambda: True, wake=True
                )
                == Duplicate.COPY
            )
            assert await worker.finish(wake.task_id, Terminal.CANCELLED)
            task = (await History(stream).lookup(wake.task_id)).task
            assert (
                task.turn_usage[0] == 1
                and task.unanswered[wake.conversation_id, wake.id] == NO_REPLY
            )

    async def test_silence_beats_delayed_reply_and_allows_exhaustion(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer
    ) -> None:
        async with (
            guards(jetstream) as (host, worker),
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            wake = await transfer(
                host, worker, opening(Budget(turns=1)), SOURCE, WORKER, []
            )
            assert not await host.finish(wake.task_id, Terminal.EXHAUSTED)
            async with (
                gated_guard(jetstream_server, host.history.stream.subjects) as (
                    late,
                    gate,
                ),
                asyncio.TaskGroup() as group,
            ):
                late.clock = host.clock
                sending = group.create_task(
                    late.reserve(
                        reply(wake, Kind.RESULT),
                        WORKER,
                        lambda: True,
                        attempt=wake.delivery_attempt,
                    )
                )
                release = await gate.attempts.get()
                assert await worker.unanswered(WORKER.name, wake)
                release.set()
            assert isinstance(sending.result(), Sent)
            assert await host.finish(wake.task_id, Terminal.EXHAUSTED)

    async def test_claimed_result_excludes_silence_and_late_evidence_cannot_reopen(
        self, jetstream: OpenJetStream
    ) -> None:
        async with guards(jetstream) as (host, worker):
            root = await transfer(
                host, worker, opening(Budget(turns=1)), SOURCE, WORKER, []
            )
            request = reply(root, Kind.RESULT)
            reserved = await worker.reserve(
                request, WORKER, lambda: True, attempt=root.delivery_attempt
            )
            assert isinstance(reserved, Reserved)
            with pytest.raises(Unavailable):
                await host.unanswered(WORKER.name, root)
            assert not await host.finish(root.task_id, Terminal.EXHAUSTED)
            assert await host.finish(root.task_id, Terminal.CANCELLED)
            receipt = await worker.confirm(reserved.envelope, request, WORKER, False)
            assert await worker.reserve(request, WORKER, lambda: True) == receipt
            assert not await worker.finish(
                root.task_id, Terminal.COMPLETED, reserved.envelope.id
            )
            worker.clock.advance(worker.remaining(root.task_id))
            expired = await worker.reserve(request, WORKER, lambda: True)
            assert_refused(expired.receipt, Reason.EXPIRED)

    async def test_only_live_expiry_winner_recovers_a_lost_ack(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer
    ) -> None:
        async with guards(jetstream) as (host, slow), asyncio.timeout(HUNG_TEST_GUARD):
            wake = await transfer(host, slow, opening(), SOURCE, WORKER)
            async with (
                gated_guard(
                    jetstream_server, host.history.stream.subjects, lose_ack=True
                ) as (fast, gate),
                asyncio.TaskGroup() as group,
            ):
                closing = group.create_task(fast.finish(wake.task_id, Terminal.EXPIRED))
                (await gate.attempts.get()).set()
            assert closing.result()
            assert not await host.finish(wake.task_id, Terminal.CANCELLED)
            host.clock.advance(host.remaining(wake.task_id))
            assert not await host.finish(wake.task_id, Terminal.EXPIRED)
            rejected = await slow.reserve(
                reply(wake, Kind.RESULT),
                WORKER,
                lambda: True,
                attempt=wake.delivery_attempt,
            )
            assert_refused(rejected.receipt, Reason.CLOSED)

    async def test_concurrent_confirmation_overtakes_owner_lookup(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer
    ) -> None:
        async with (
            guards(jetstream) as (host, worker),
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            root = await transfer(host, worker, opening(), SOURCE, WORKER)
            async with delayed_lookup(
                jetstream_server, host.history.stream, root.task_id
            ) as history:
                assert await host.finish(root.task_id, Terminal.CANCELLED)
            assert history.cached(root.task_id).outcome == Terminal.CANCELLED

    @pytest.mark.parametrize("reason", [NO_REPLY, "RuntimeError", "CancelledError"])
    async def test_only_the_peer_wait_fails_before_a_queued_request(
        self, jetstream: OpenJetStream, tmp_path: Path, reason: str
    ) -> None:
        team = Team("review")
        started = asyncio.Event()
        release = asyncio.Event()
        later = asyncio.Event()
        observed = []

        @team.entry
        @team.agent(peers=["reviewer"])
        async def lead(text: str) -> str:
            observed.append(text)
            if text == "later":
                later.set()
                return text
            try:
                return await ask("reviewer", text)
            except AskError as error:
                observed.append(str(error))
                return "handled"

        @team.agent(peers=["lead"])
        async def reviewer(text: str) -> None:
            started.set()
            await release.wait()
            if reason == "RuntimeError":
                raise RuntimeError("private detail")
            if reason == "CancelledError":
                child = asyncio.create_task(asyncio.Event().wait())
                child.cancel()
                await child

        async with (
            guards(jetstream, 1) as (host,),
            retained_team(team, host, tmp_path),
            asyncio.timeout(HUNG_TEST_GUARD),
            asyncio.TaskGroup() as group,
        ):
            result = group.create_task(team.ask("review"))
            await started.wait()
            await team.place("later")
            release.set()
            assert await result == "handled"
            await later.wait()
            assert observed == [
                "review",
                f"reviewer {NoticeKind.TURN_FAILED} ({reason})",
                "later",
            ]

    async def test_host_ask_preserves_pending_failure_and_nested_queue_order(
        self, jetstream: OpenJetStream, tmp_path: Path, broker_relay: BrokerRelay
    ) -> None:
        team = Team("queue")
        handled = []

        @team.entry
        @team.agent(peers=["worker"])
        async def lead(text: str) -> str:
            handled.append(text)
            try:
                return await ask("worker", text)
            except AskError as error:
                handled.append(str(error))
                return "handled"

        @team.agent(peers=["lead"])
        async def worker(text: str) -> str:
            if text == "first":
                raise RuntimeError("private detail")
            return text

        async with (
            guards(jetstream) as (host, reader),
            retained_team(team, host, tmp_path),
            asyncio.TaskGroup() as group,
        ):
            with hold_receipt(broker_relay, "worker"):
                await team.place("first")
                await broker_relay.held.wait()
                await wait_for_history(reader, lambda tasks: bool(tasks[0].unanswered))
                await team.place("second")
                result = group.create_task(team.ask("third"))
                await wait_for_history(reader, lambda tasks: len(tasks) == 3)
            assert await result == "third"
            assert handled == [
                "first",
                f"worker {NoticeKind.TURN_FAILED} (RuntimeError)",
                "second",
                "third",
            ]

    async def test_full_inbox_bounds_the_wait_and_recovers_without_false_silence(
        self, jetstream: OpenJetStream, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(SidecarSettings.env_var("inbox_capacity"), "1")
        clock = EpochClock(1.0)
        team = Team("queue", clock=clock)
        held = Hold[str]()
        queued = asyncio.Event()
        handled = []

        @team.entry
        @team.agent(peers=["worker"])
        async def lead(text: str) -> str:
            handled.append(text)
            if text == "queued":
                queued.set()
                return text
            return await ask("worker", text)

        @team.agent(peers=["lead"])
        async def worker(text: str) -> str:
            await held(text)
            return text

        async with (
            guards(jetstream) as (host, reader),
            retained_team(team, host, tmp_path),
        ):
            budget = Budget(timeout=5)
            asking = asyncio.create_task(team.ask("full", budget=budget))
            try:
                await held.entered.wait()
                await team.place("queued")
                held.release.set()
                await wait_for_history(
                    reader,
                    lambda tasks: any(
                        step.kind == Kind.RESULT and step.published
                        for step in tasks[0].sends.values()
                    ),
                )
                clock.advance(budget.timeout)
                with pytest.raises(AskError, match="timeout"):
                    await asking
                await queued.wait()
                assert await team.ask("next") == "next"
                await reader.history.refresh()
                first, *_ = reader.history.tasks()
                assert not first.unanswered
                assert handled == ["full", "queued", "next"]
            finally:
                held.release.set()
                asking.cancel()
                await asyncio.gather(asking, return_exceptions=True)

    async def test_shutdown_cancels_the_actual_turn_without_reporting_silence(
        self, jetstream: OpenJetStream, tmp_path: Path
    ) -> None:
        team = Team("cancel")
        held = Hold[str]()
        team.add("worker", held)
        async with guards(jetstream) as (host, reader):
            async with retained_team(team, host, tmp_path):
                await team.place("work")
                await held.entered.wait()
            assert held.cancellations == 1
            await reader.history.refresh()
            (task,) = reader.history.tasks()
            assert not task.unanswered

    async def test_independent_tasks_compete_for_the_final_host_slot(
        self, jetstream: OpenJetStream, tmp_path: Path
    ) -> None:
        staff = Workforce(tmp_path)
        async with (
            guards(jetstream) as (host, reader),
            asyncio.timeout(HUNG_TEST_GUARD),
            staff.competing_managers(host) as (left, right),
        ):
            results = await asyncio.gather(hire(*left, "worker"), hire(*right, "other"))
            assert set(results) == {ManagementStatus.OK, ManagementStatus.DENIED}
            for (_, wake), result in zip((left, right), results, strict=True):
                task = (await reader.history.lookup(wake.task_id)).task
                (decision,) = task.mutations.values()
                assert decision.outcome.result == result

    async def test_both_results_arrive_before_request_receipts(
        self, jetstream: OpenJetStream, jetstream_server: RunningServer
    ) -> None:
        manager = SpawnContract(WORKER.name, [SOURCE.name, "reviewer"])
        reviewer = SpawnContract("reviewer", [manager.name])
        request = opening(Budget(turns=2))
        request.delegates[manager.name] = presets.review()
        starts = []
        async with (
            guards(jetstream, 3) as (host, lead, peer),
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            with host.waiting(
                SOURCE.name, request.operation_id, request.operation_id, owner=True
            ):
                async with before_receipt(
                    jetstream_server, host, lead, request, SOURCE, manager, starts
                ) as root:
                    delegate = reply(root, Delegation(delegate_to=reviewer.name))
                    with lead.waiting(
                        manager.name, delegate.operation_id, root.task_id
                    ):
                        async with before_receipt(
                            jetstream_server,
                            lead,
                            peer,
                            delegate,
                            manager,
                            reviewer,
                            starts,
                        ) as assignment:
                            review = reply(assignment, Kind.RESULT)
                            reviewed = await transfer(
                                peer,
                                lead,
                                review,
                                reviewer,
                                manager,
                                wake=False,
                            )
                            assert (
                                await peer.reserve(
                                    review,
                                    reviewer,
                                    lambda: True,
                                    attempt=assignment.delivery_attempt,
                                )
                            ).receipt.message_id == reviewed.id
                            assert not await lead.finish(
                                root.task_id, Terminal.COMPLETED, reviewed.id
                            )
                    report = reply(root, Kind.RESULT)
                    result = await transfer(
                        lead, host, report, manager, SOURCE, wake=False
                    )
                    assert await host.finish(
                        root.task_id, Terminal.COMPLETED, result.id
                    )
                    assert (
                        await lead.reserve(
                            report,
                            manager,
                            lambda: True,
                            attempt=root.delivery_attempt,
                        )
                    ).receipt.message_id == result.id
            assert starts == [root, assignment]
            assert (await peer.history.lookup(root.task_id)).task.turn_usage == (4, 2)

    @pytest.mark.parametrize("outcome", ["silent", "failed", "cancelled"])
    async def test_slow_queued_turn_cannot_hide_failure_or_be_dropped(
        self, jetstream: OpenJetStream, tmp_path: Path, outcome: str
    ) -> None:
        team = Team("queue")
        first, later = Hold[str](), Hold[str]()
        handled = []

        @team.agent()
        async def worker(text: str) -> str | None:
            handled.append(text)
            if text == "later":
                await later(text)
                return "done"
            await first(text)
            if outcome == "failed":
                raise RuntimeError("private detail")
            if outcome == "cancelled":
                child = asyncio.create_task(asyncio.sleep(0))
                child.cancel()
                await child
            return None

        async with (
            guards(jetstream, 1) as (guard,),
            retained_team(team, guard, tmp_path),
        ):
            asking = asyncio.create_task(team.ask("first"))
            try:
                await first.entered.wait()
                await team.place("later")
                first.release.set()
                await later.entered.wait()
                with pytest.raises(AskError, match="worker turn_failed") as error:
                    await asking
                assert "private detail" not in str(error.value)
                assert not later.finished.is_set()
                assert handled == ["first", "later"]
            finally:
                first.release.set()
                later.release.set()
                await asyncio.gather(asking, return_exceptions=True)
            await later.finished.wait()
