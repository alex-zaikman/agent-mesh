"""Live authenticated relay routes."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from time import time
from uuid import uuid4

import pytest

from agentmesh.bridge.errors import BridgeClosed
from agentmesh.broker.leaf import MAX_LEASE
from agentmesh.broker.server import HOST
from agentmesh.bus.client import connect
from agentmesh.bus.errors import ConnectionFailed
from agentmesh.contract.approval import APPROVAL_TOOL, Proposal, Verdict
from agentmesh.contract.remote import (
    Assignment,
    Binding,
    Effect,
    Grant,
    Outcome,
    Request,
    Result,
)
from agentmesh.contract.subjects import relay_subject
from agentmesh.contract.trace import DeliveryContext
from agentmesh.database.tasks import JournalUnavailable
from agentmesh.spawner import (
    AgentNameInUse,
    AgentNotice,
    Budget,
    Kind,
    NoticeKind,
    Reason,
    Refused,
    SpawnContract,
    Status,
    Team,
    open_mesh,
    presets,
    serve_worker,
)
from agentmesh.spawner.transport import Session
from agentmesh.steering.chat import Question, Update
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.chat import Participant as Actor
from tests.toolkit.chat import Workforce, arguments, card, shim
from tests.toolkit.clock import loop_clock
from tests.toolkit.hub import PEER, ROUTE, hub, interrupted, remote_team
from tests.toolkit.servers import pinned

MODES = [(False, False), (True, True), (False, True), (True, False)]


@pytest.mark.parametrize("modes", MODES)
async def test_both_hosts_exchange_live_frames(
    tmp_path: Path, modes: tuple[bool, bool], caplog: pytest.LogCaptureFixture
) -> None:
    binding = Binding(owner="owner", name="peer", requester="manager")
    grant = Grant(
        assignment=Assignment(
            proxy=uuid4(), task=uuid4(), branch=uuid4(), message=uuid4(), attempt=1
        )
    )

    async def accept(request: Request) -> Result:
        return Result(ok=request == grant, seconds=1)

    async with asyncio.timeout(12), hub(tmp_path, modes) as (a, b):
        left, right = Session(a, binding, accept), Session(b, binding, accept)

        async def listen() -> None:
            async with right.open(worker=True):
                await right.closed.wait()

        async with asyncio.TaskGroup() as group:
            group.create_task(listen())
            async with left.open():
                await right.mutual.wait()
                assert (
                    await right.call(grant, 2)
                    == await left.call(grant, 2)
                    == Result(ok=True, seconds=1)
                )
                forbidden = relay_subject(a.host, b.host)
                await right.connection.publish(forbidden, b"refused")
                await right.connection.subscribe(relay_subject(b.host, a.host))
                await right.connection.flush()
                violations = [
                    str(record.exc_info[1]).lower()
                    for record in caplog.records
                    if record.exc_info
                    and "permissions violation" in str(record.exc_info[1]).lower()
                ]
                assert any(
                    "publish" in entry and forbidden in entry for entry in violations
                )
                assert any(
                    "subscription" in entry and relay_subject(b.host, a.host) in entry
                    for entry in violations
                )
                assert (
                    await left.call(grant, 2)
                    == await right.call(grant, 2)
                    == Result(ok=True, seconds=1)
                )
        assert not right.live()


@pytest.mark.parametrize("modes", MODES)
async def test_named_remote_reply(tmp_path: Path, modes: tuple[bool, bool]) -> None:
    manager, worker = Actor(), Actor()
    worker.release.clear()
    async with (
        asyncio.timeout(16),
        hub(tmp_path, modes) as (a, b),
        asyncio.TaskGroup() as group,
        open_mesh(pinned()) as mesh,
    ):
        owner = await mesh.spawn(SpawnContract("manager", ["peer"]), manager.start)
        team = Team(mesh)
        group.create_task(serve_worker(b, "owner", ROUTE, worker.start))
        proxy = await team.attach_remote(a, "owner", PEER, ROUTE)
        grant = presets.notification()
        opening = await mesh.start_task(
            owner,
            "peer",
            "question",
            conversation=presets.request_reply(),
            delegates={"peer": grant},
        )
        parent = await worker.messages.get()
        assert (parent.message_id, parent.grant, await worker.turns.get()) == (
            opening.message_id,
            grant,
            "question",
        )
        await worker.reply(parent, Kind.RESULT, "reply")
        worker.release.set()
        result = await manager.messages.get()
        assert (result.in_reply_to, result.task_id, await manager.turns.get()) == (
            parent.message_id,
            opening.task_id,
            "reply",
        )
        await team.wait_remote(proxy, opening.message_id)
        await proxy.stop()
        refused = await mesh.start_task(owner, "peer", "offline")
        assert isinstance(refused, Refused) and refused.code == Reason.PERMISSION


@pytest.mark.parametrize("approve", [True, False])
async def test_remote_card_belongs_to_original_caller(
    tmp_path: Path, approve: bool
) -> None:
    async with remote_team(tmp_path) as team:
        thread, parent = await team.start()
        worker = team.staff["peer"]
        await team.manager.client.delegate("peer", "check", parent=parent)
        wake = await worker.messages.get()
        data = dict(
            **arguments(wake), action="inspect", target="build", reason="review"
        )
        async with shim(worker) as client, asyncio.TaskGroup() as group:
            pending = group.create_task(client.call_tool(APPROVAL_TOOL, data))
            click = await card(team.chat, approve)
            team.chat.incoming.put_nowait(replace(click, card="other"))
            await team.post(
                thread, Update("This card is expired, invalid or already decided.")
            )
            assert not pending.done()
            team.chat.incoming.put_nowait(click)
            expected = {True: "approved", False: "denied"}[approve]
            status = {True: "Approval", False: "Denial"}[approve]
            await team.post(
                thread, Update(f"{status} recorded. Awaiting the caller's outcome.")
            )
            assert (await pending).structured_content == {
                "trace_id": worker.trace_id.hex,
                "operation_id": data["operation_id"],
                "result": expected,
            }
            await team.post(
                thread,
                Update(
                    f"{data['operation_id']} · Decision {expected}. Worker receipt confirmed."
                ),
            )
            repeat = await client.call_tool(APPROVAL_TOOL, data)
            assert repeat.structured_content == {
                "trace_id": worker.trace_id.hex,
                "operation_id": data["operation_id"],
                "result": "unavailable",
            }


async def question_flow(team: Workforce) -> tuple[str, DeliveryContext]:
    thread, opening = await team.start()
    manager, worker = team.manager, team.staff["peer"]
    team.chat.send("Linux", thread)
    await team.post(thread, Update("Sent to the manager."))
    direction = await manager.messages.get()
    await manager.client.delegate("peer", "Linux", parent=direction)
    assignment = await worker.messages.get()
    await worker.reply(assignment, Kind.QUESTION, "distro?")
    worker.release.set()
    question = await manager.messages.get()
    await manager.reply(direction, Kind.QUESTION, "distro?")
    await team.post(thread, Question("distro?"))
    team.chat.send("Ubuntu", thread)
    await team.post(thread, Update("Sent to the manager."))
    answer = await manager.messages.get()
    worker.release.clear()
    await manager.reply(question, Kind.ANSWER, "Ubuntu")
    response = await worker.messages.get()
    await worker.reply(response, Kind.RESULT, "passed")
    result = await manager.messages.get()
    assert (assignment.hops, question.hops, response.hops, result.hops) == (
        3,
        4,
        5,
        6,
    )
    assert (response.in_reply_to, result.in_reply_to) == (
        question.message_id,
        response.message_id,
    )
    assert (
        result.conversation_id == assignment.conversation_id != opening.conversation_id
    )
    assert result.task_id == answer.task_id == opening.task_id
    return thread, answer


async def test_nine_turn_remote_question_stops_before_final_report(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with remote_team(tmp_path, turns=9) as team:
        thread, _ = await question_flow(team)
        await team.post(thread, Update("Work stopped (turns)."))
        assert "remote receipt unconfirmed" not in caplog.text


async def test_ten_turn_remote_question(tmp_path: Path) -> None:
    async with remote_team(tmp_path, turns=10) as team:
        thread, answer = await question_flow(team)
        team.staff["peer"].release.set()
        manager = team.manager
        await manager.reply(answer, Kind.RESULT, "checked")
        await team.post(thread, Update("checked"))


async def test_replacement_cannot_answer_an_old_branch(tmp_path: Path) -> None:
    manager, first, second = Actor(), Actor(), Actor()
    first.release.clear()
    async with (
        asyncio.timeout(22),
        hub(tmp_path) as (a, b),
        asyncio.TaskGroup() as group,
        open_mesh(pinned()) as mesh,
    ):
        owner = await mesh.spawn(SpawnContract("manager", ["peer"]), manager.start)
        team = Team(mesh)
        old_service = group.create_task(serve_worker(b, "owner", ROUTE, first.start))
        proxy = await team.attach_remote(a, "owner", PEER, ROUTE)
        with pytest.raises(AgentNameInUse):
            await team.attach_remote(a, "owner", PEER, ROUTE)
        opening = await mesh.start_task(
            owner, "peer", "one", conversation=presets.collaboration()
        )
        wake = await first.messages.get()
        await first.reply(wake, Kind.QUESTION, "unit?")
        question = await manager.messages.get()
        await proxy.stop()
        await old_service
        with pytest.raises(AgentNameInUse):
            await mesh.spawn(ROUTE, second.start)
        group.create_task(serve_worker(b, "owner", ROUTE, second.start))
        await team.attach_remote(a, "owner", PEER, ROUTE)
        refused = await manager.client.reply(Kind.ANSWER, "ms", parent=question)
        assert isinstance(refused, Refused) and refused.code == Reason.PERMISSION
        replay = await mesh.start_task(
            owner,
            "peer",
            "one",
            conversation=presets.collaboration(),
            operation_id=opening.operation_id,
        )
        assert replay.message_id == opening.message_id
        fresh = await mesh.start_task(owner, "peer", "new")
        assert (await second.messages.get()).task_id == fresh.task_id
        assert await second.turns.get() == "new"


async def test_last_admitted_wake_cannot_obtain_consent(tmp_path: Path) -> None:
    async with remote_team(tmp_path, turns=3) as team:
        thread, parent = await team.start()
        worker = team.staff["peer"]
        await team.manager.client.delegate("peer", "check", parent=parent)
        wake = await worker.messages.get()
        proposal = Proposal(
            **arguments(wake), action="inspect", target="build", reason="review"
        )
        assert (
            await worker.client.request_approval(proposal)
        ).result == Verdict.UNAVAILABLE
        refused = await worker.client.reply(Kind.RESULT, "done", parent=wake)
        assert isinstance(refused, Refused) and refused.code == Reason.TURNS
        worker.release.set()
        await team.post(thread, Update("Work stopped (turns)."))


async def test_upstream_loss_expires_before_leaf_reconnect(tmp_path: Path) -> None:
    relay = BrokerRelay()
    binding = Binding(owner="owner", name="peer", requester="manager")

    async def accept(request: Request) -> Result:
        return Result(ok=True)

    async with (
        asyncio.timeout(22),
        hub(tmp_path, (False, True)) as (a, b),
        relay.forward(int(b.hub.split(":")[1])) as port,
    ):
        left = Session(a, binding, accept)
        right = Session(replace(b, hub=f"{HOST}:{port}"), binding, accept)

        async def listen() -> None:
            async with left.open(worker=True):
                await left.closed.wait()

        async with asyncio.TaskGroup() as group:
            group.create_task(listen())
            async with right.open():
                await left.mutual.wait()
                await relay.accepted.get()
                closed_at_accept = []
                relay.on_accept = lambda: closed_at_accept.append(right.closed.is_set())
                lost = asyncio.get_running_loop().time()
                await relay.drop_next()
                await right.connection.flush()
                await right.closed.wait()
                reconnect = await relay.accepted.get()
                assert closed_at_accept[0]
                assert reconnect - lost > right.link.lease
                assert not right.live() and not left.live()


async def test_direct_tls_rejects_wrong_name_and_wrong_user(tmp_path: Path) -> None:
    async with hub(tmp_path) as (a, b), a.endpoint() as (url, password, tls):
        with pytest.raises((ConnectionFailed, OSError)):
            async with connect(
                url.replace(HOST, "localhost"),
                user=a.host,
                password=password,
                tls=tls,
                reconnect=False,
            ):
                pytest.fail("accepted wrong hostname")
        with pytest.raises(ConnectionFailed):
            async with connect(
                url, user=b.host, password=password, tls=tls, reconnect=False
            ):
                pytest.fail("accepted wrong principal")
        async with (
            connect(
                url, user=a.host, password=password, tls=tls, reconnect=False
            ) as client,
            b.endpoint() as (other, secret, trust),
            connect(
                other, user=b.host, password=secret, tls=trust, reconnect=False
            ) as peer,
        ):
            route = relay_subject(a.host, b.host)
            sub = await peer.subscribe(route)
            await peer.flush()
            await client.publish(route, b"control")
            assert (await sub.next(2)).payload == b"control"


async def test_reconcile_only_updates_original_thread_without_a_wake(
    tmp_path: Path,
) -> None:
    team = Workforce(tmp_path)
    peer = team.staff["peer"]
    async with (
        asyncio.timeout(20),
        hub(tmp_path) as (a, b),
        asyncio.TaskGroup() as group,
        team.configured(team.chat, "owner", local=False) as host,
    ):
        owner, worker, identity = await interrupted(a, b)
        with pytest.raises(JournalUnavailable):
            await worker.claim(identity, time() + 300, Verdict.APPROVED, True, "digest")
        group.create_task(serve_worker(b, "owner", ROUTE, peer.start))
        await host.team.attach_remote(a, "owner", PEER, ROUTE)
        await team.post(
            "old",
            Update(
                f"{identity.operation} · Decision approved. Worker receipt unknown. File effect unknown."
            ),
        )
        host.approvals.open(uuid4(), "new")
        evidence = Outcome(evidence=identity, received=True, effect=Effect.CREATED)
        await worker.observe(evidence)
        await host.team.reconcile_remote()
        await team.post(
            "old",
            Update(
                f"{identity.operation} · Decision approved. Worker receipt confirmed. File effect created."
            ),
        )
        await host.team.reconcile_remote()
        assert (await owner.read(identity))[0].outcome == evidence
        assert peer.turns.empty() and team.chat.posts.empty()


async def test_completed_branch_invalidates_open_card(tmp_path: Path) -> None:
    async with remote_team(tmp_path) as team, asyncio.TaskGroup() as group:
        thread, parent = await team.start()
        worker = team.staff["peer"]
        await team.manager.client.delegate("peer", "check", parent=parent)
        wake = await worker.messages.get()
        proposal = Proposal(
            **arguments(wake), action="inspect", target="build", reason="review"
        )
        pending = group.create_task(worker.client.request_approval(proposal))
        click = await card(team.chat, True)
        await worker.reply(wake, Kind.RESULT, "finished")
        result = await team.manager.messages.get()
        assert result.in_reply_to == wake.message_id
        team.chat.incoming.put_nowait(click)
        await team.post(
            thread, Update("This card is expired, invalid or already decided.")
        )
        assert (await pending).result == Verdict.UNAVAILABLE
        await team.manager.reply(parent, Kind.RESULT, "closed")
        await team.post(thread, Update("closed"))


@pytest.mark.parametrize("remote_first", [True, False])
async def test_two_published_results_compete_for_one_remaining_turn(
    tmp_path: Path, remote_first: bool
) -> None:
    lead, remote, local, root = Actor(), Actor(), Actor(), Actor()
    lead.release.clear()
    remote.release.clear()
    notices: asyncio.Queue[AgentNotice] = asyncio.Queue()
    async with (
        asyncio.timeout(18),
        hub(tmp_path) as (a, b),
        asyncio.TaskGroup() as group,
        open_mesh(pinned()) as mesh,
    ):
        requester = await mesh.spawn(SpawnContract("root", ["manager"]), root.start)
        await mesh.spawn(
            SpawnContract("manager", ["root", "local", "peer"]),
            lead.start,
            on_notice=notices.put_nowait,
        )
        await mesh.spawn(SpawnContract("local", ["manager"]), local.start)
        group.create_task(serve_worker(b, "owner", ROUTE, remote.start))
        proxy = await Team(mesh).attach_remote(a, "owner", PEER, ROUTE)
        opening = await mesh.start_task(
            requester,
            "manager",
            "run",
            budget=Budget(turns=4),
            delegates={"manager": presets.request_reply()},
        )
        parent = await lead.messages.get()
        await lead.client.delegate("local", "first", parent=parent)
        await lead.client.delegate("peer", "second", parent=parent)
        local_wake, remote_wake = (
            await local.messages.get(),
            await remote.messages.get(),
        )
        first, last = {
            True: ((remote, remote_wake), (local, local_wake)),
            False: ((local, local_wake), (remote, remote_wake)),
        }[remote_first]
        winner = await first[0].client.reply(Kind.RESULT, "winner", parent=first[1])
        loser = await last[0].client.reply(Kind.RESULT, "loser", parent=last[1])
        remote.release.set()
        lead.release.set()
        delivered = await lead.messages.get()
        assert (delivered.task_id, delivered.message_id, delivered.status) == (
            opening.task_id,
            winner.message_id,
            Status.CLOSED,
        )
        used = (await notices.get()).notice
        refused = (await notices.get()).notice
        assert [
            (n.envelope_id, n.kind, n.reason, n.used, n.limit) for n in (used, refused)
        ] == [
            (m.message_id, NoticeKind.BUDGET_EXHAUSTED, Reason.TURNS, 4, 4)
            for m in (winner, loser)
        ]
        assert lead.messages.empty()
        await proxy.stop()


@pytest.mark.parametrize("leaf", [False, True])
async def test_lease_expiry_invalidates_a_pending_card_before_any_callback(
    tmp_path: Path, leaf: bool
) -> None:
    with loop_clock() as clock:
        async with remote_team(tmp_path, modes=(leaf, leaf)) as team:
            thread, parent = await team.start()
            worker = team.staff["peer"]
            await team.manager.client.delegate("peer", "check", parent=parent)
            wake = await worker.messages.get()
            request = Proposal(
                **arguments(wake), action="read", target="build", reason="review"
            )
            pending = asyncio.create_task(worker.client.request_approval(request))
            try:
                click = await card(team.chat, True)
                clock.advance(MAX_LEASE + 1)
                assert not team.host.approvals.decide(click)
                with pytest.raises(BridgeClosed):
                    await pending
                await team.post(
                    thread, Update("Remote work unconfirmed. Check outstanding work.")
                )
            finally:
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)


@pytest.mark.parametrize("leaf", [False, True])
async def test_pending_card_cannot_authorize_a_reconnected_worker(
    tmp_path: Path, leaf: bool
) -> None:
    relay = BrokerRelay()
    team = Workforce(tmp_path)
    worker = team.staff["peer"]
    worker.release.clear()
    async with (
        asyncio.timeout(35),
        hub(tmp_path, (leaf, leaf)) as (a, b),
        relay.forward(int(b.hub.split(":")[1])) as port,
        asyncio.TaskGroup() as services,
        team.configured(team.chat, "owner", local=False) as host,
    ):
        old = services.create_task(
            serve_worker(replace(b, hub=f"{HOST}:{port}"), "owner", ROUTE, worker.start)
        )
        proxy = await host.team.attach_remote(a, "owner", PEER, ROUTE)
        async with asyncio.TaskGroup() as jobs:
            jobs.create_task(host.run())
            thread, parent = await team.start()
            await team.manager.client.delegate("peer", "check", parent=parent)
            wake = await worker.messages.get()
            data = dict(
                **arguments(wake), action="inspect", target="build", reason="review"
            )
            pending = asyncio.create_task(
                worker.client.request_approval(Proposal(**data))
            )
            try:
                click = await card(team.chat, True)
                await relay.drop_next()
                await old
                with pytest.raises(BridgeClosed):
                    await pending
                await team.post(
                    thread, Update("Remote work unconfirmed. Check outstanding work.")
                )
            finally:
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
            await proxy.stop()
            services.create_task(serve_worker(b, "owner", ROUTE, worker.start))
            await host.team.attach_remote(a, "owner", PEER, ROUTE)
            fresh, opening = await team.start()
            await team.manager.client.delegate("peer", "fresh", parent=opening)
            new = await worker.messages.get()
            proposal = Proposal(
                **arguments(new), action="inspect", target="build", reason="review"
            )
            async with asyncio.TaskGroup() as requests:
                current = requests.create_task(worker.client.request_approval(proposal))
                new_click = await card(team.chat, False)
                team.chat.incoming.put_nowait(click)
                await team.post(
                    thread, Update("This card is expired, invalid or already decided.")
                )
                assert not current.done()
                team.chat.incoming.put_nowait(new_click)
                await team.post(
                    fresh, Update("Denial recorded. Awaiting the caller's outcome.")
                )
                assert (await current).result == Verdict.DENIED
                await team.post(
                    fresh,
                    Update(
                        f"{proposal.operation_id} · Decision denied. Worker receipt confirmed."
                    ),
                )
            team.chat.incoming.put_nowait(None)
