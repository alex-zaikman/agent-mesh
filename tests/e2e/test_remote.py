"""Live authenticated relay routes."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from time import time
from uuid import uuid4

import pytest

from agentmesh.broker.server import HOST
from agentmesh.bus.client import connect
from agentmesh.bus.errors import ConnectionFailed
from agentmesh.contract.approval import APPROVAL_TOOL, Proposal, Verdict
from agentmesh.contract.remote import (
    Assignment,
    Binding,
    Grant,
    Outcome,
    Request,
    Result,
)
from agentmesh.contract.subjects import relay_subject
from agentmesh.database.tasks import JournalUnavailable
from agentmesh.spawner import (
    AgentNameInUse,
    Kind,
    Reason,
    Refused,
    SpawnContract,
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
            async with right.open():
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
        opening = await mesh.start_task(
            owner, "peer", "question", conversation=presets.request_reply()
        )
        parent = await worker.messages.get()
        assert (parent.message_id, await worker.turns.get()) == (
            opening.message_id,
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
                "operation_id": data["operation_id"],
                "result": "unavailable",
            }


async def test_ten_turn_remote_question(tmp_path: Path) -> None:
    async with remote_team(tmp_path, turns=10) as team:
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
        worker.release.set()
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
            result.conversation_id
            == assignment.conversation_id
            != opening.conversation_id
        )
        assert result.task_id == answer.task_id == opening.task_id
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
            async with left.open():
                await left.closed.wait()

        async with asyncio.TaskGroup() as group:
            group.create_task(listen())
            async with right.open():
                await left.mutual.wait()
                await relay.accepted.get()
                lost = asyncio.get_running_loop().time()
                await relay.drop_next()
                await right.connection.flush()
                await right.closed.wait()
                reconnect = await relay.accepted.get()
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
        evidence = Outcome(evidence=identity, received=True, effect="created")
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
