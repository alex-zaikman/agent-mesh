"""Exercise a private manager through the public mesh and real bridge."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path

import pytest

from agentmesh.bridge.client import connect
from agentmesh.bridge.errors import BridgeError
from agentmesh.contract.approval import APPROVAL_TOOL, Proposal
from agentmesh.contract.errors import ContractError
from agentmesh.contract.subjects import agent_subject
from agentmesh.contract.team import SEND_TOOL, ManagementStatus
from agentmesh.spawner import Kind, SpawnContract
from agentmesh.spawner.manager import STEER
from agentmesh.steering.chat import Question, Update
from tests.toolkit.chat import LocalChat, Workforce, arguments, card, hire, shim
from tests.toolkit.slack import SlackPeer


class TestManager:
    async def test_manager_configured_before_slack_connects(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        peer = SlackPeer()
        async with asyncio.timeout(15), peer.server:
            chat = peer.client()
            async with (
                team.configured(chat, chat.owner) as host,
                chat,
                asyncio.TaskGroup() as group,
            ):
                peer.ws = await peer.sessions.get()
                await peer.message(ts=f"{peer.opened_at:.9f}")
                running = group.create_task(host.run())
                assert await team.manager.turns.get() == "work"
                running.cancel()

    async def test_startup_accepts_queued_request_once_and_ignores_previous_session(
        self, tmp_path: Path
    ) -> None:
        previous = LocalChat().send("previous session")
        team = Workforce(tmp_path)
        team.chat.incoming.put_nowait(previous)
        first = team.chat.send("during startup")
        team.chat.incoming.put_nowait(first)
        async with team.run():
            later = team.chat.send("after startup")
            assert await team.manager.turns.get() == "during startup"
            await team.post(
                later.thread,
                Update(f"Already working. Reply in thread {first.thread}."),
            )
            opening = await team.manager.messages.get()
            await team.manager.reply(opening, Kind.UPDATE, "working")
            await team.post(first.thread, Update("working"))
            await team.manager.reply(opening, Kind.RESULT, "done")
            await team.post(first.thread, Update("done"))

    async def test_steer_answer_steer_and_reuse(self, tmp_path: Path) -> None:
        team = Workforce(tmp_path)
        chat, manager = team.chat, team.manager
        async with team.run():
            chat.send("ignore", actor="stranger")
            event = chat.send("review")
            chat.incoming.put_nowait(event)
            chat.send("linux", event.thread)
            opening = await manager.messages.get()
            assert await manager.turns.get() == "review"
            await team.post(event.thread, Update("Waiting for the manager."))
            await manager.reply(opening, Kind.UPDATE, "working")
            await team.post(event.thread, Update("working"))
            await team.post(event.thread, Update("Sent to the manager."))
            direction = await manager.messages.get()
            assert (direction.task_id, direction.kind, direction.hops) == (
                opening.task_id,
                STEER,
                2,
            )
            assert await manager.turns.get() == "linux"
            await manager.reply(direction, Kind.QUESTION, "which?")
            await team.post(event.thread, Question("which?"))
            chat.send("Ubuntu", event.thread)
            chat.send("smoke", event.thread)
            await team.post(event.thread, Update("Sent to the manager."))
            await team.post(event.thread, Update("Sent to the manager."))
            answer = await manager.messages.get()
            steer = await manager.messages.get()
            assert (answer.kind, steer.kind, steer.in_reply_to, steer.hops) == (
                Kind.ANSWER,
                STEER,
                answer.in_reply_to,
                5,
            )
            await manager.reply(steer, Kind.RESULT, "done")
            await team.post(event.thread, Update("done"))
            chat.send("late", event.thread)
            await team.post(event.thread, Update("No active job here. Send a new DM."))
            _, new = await team.start()
            assert new.task_id != opening.task_id
            assert [s.contract.name for s in team.launches] == ["peer", "manager"]
            assert "on behalf of owner" in team.launches[-1].config.role

    async def test_worker_result_queued_during_delegation(self, tmp_path: Path) -> None:
        team = Workforce(tmp_path)
        manager = team.manager
        manager.release.clear()
        async with team.run():
            thread, opening = await team.start()
            role = team.launches[-1].config.role
            assert "End your turn after delegating or asking a question" in role
            assert "Never sleep or poll for replies" in role
            assert await manager.turns.get() == "run"
            assert await hire(manager, opening, "worker") == ManagementStatus.OK
            await manager.client.delegate("worker", "17 + 25", parent=opening)
            worker = team.staff["worker"]
            await worker.reply(await worker.messages.get(), Kind.RESULT, "42")
            assert manager.messages.empty()
            manager.release.set()
            result = await manager.messages.get()
            assert (result.task_id, result.kind) == (opening.task_id, Kind.RESULT)
            answer = await manager.turns.get()
            await manager.reply(opening, Kind.RESULT, f"Verified {answer}")
            await team.post(thread, Update("Verified 42"))

    async def test_mixed_team_and_ten_turn_path(self, tmp_path: Path) -> None:
        team = Workforce(tmp_path, turns=10)
        manager = team.manager
        manager.release.clear()
        async with team.run():
            thread, opening = await team.start()
            assert await hire(manager, opening, "worker") == ManagementStatus.OK
            assert await hire(manager, opening, "other") == ManagementStatus.OK
            assert await hire(manager, opening, "owner") == ManagementStatus.DENIED
            manager.release.set()
            team.chat.send("Linux", thread)
            await team.post(thread, Update("Sent to the manager."))
            direction = await manager.messages.get()
            worker = team.staff["worker"]
            await manager.client.delegate("worker", "Linux", parent=direction)
            assignment = await worker.messages.get()
            await worker.reply(assignment, Kind.QUESTION, "distro?")
            question = await manager.messages.get()
            await manager.reply(direction, Kind.QUESTION, "distro?")
            await team.post(thread, Question("distro?"))
            team.chat.send("Ubuntu", thread)
            await team.post(thread, Update("Sent to the manager."))
            answer = await manager.messages.get()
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
            assert (
                result.conversation_id
                == assignment.conversation_id
                != opening.conversation_id
            )
            assert answer.conversation_id == opening.conversation_id
            assert result.task_id == answer.task_id == opening.task_id
            await manager.reply(answer, Kind.RESULT, "checked")
            await team.post(thread, Update("checked"))
            assert {agent.name for agent in team.host.team.members} == {
                "peer",
                "manager",
            }

    async def test_installed_shim_two_decisions_while_sending(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        team.manager.release.clear()
        async with team.run():
            thread, wake = await team.start()
            first = dict(
                **arguments(wake), action="test", target="linux", reason="check build"
            )
            second = dict(
                **arguments(wake), action="test", target="mac", reason="check build"
            )
            async with shim(team.manager) as client, asyncio.TaskGroup() as group:
                pending = group.create_task(client.call_tool(APPROVAL_TOOL, first))
                no = await card(team.chat, False)
                other = group.create_task(client.call_tool(APPROVAL_TOOL, second))
                yes = await card(team.chat, True)
                stale = await client.call_tool(
                    APPROVAL_TOOL, {**first, "delivery_attempt": 2}
                )
                stale_trace = stale.structured_content["trace_id"]
                assert stale_trace != team.manager.trace_id.hex
                assert stale.structured_content == {
                    "trace_id": stale_trace,
                    "operation_id": first["operation_id"],
                    "result": "unavailable",
                }
                changed = await client.call_tool(
                    APPROVAL_TOOL, {**first, "target": "other"}
                )
                assert changed.structured_content == {
                    **stale.structured_content,
                    "trace_id": team.manager.trace_id.hex,
                }
                receipt = await client.call_tool(
                    SEND_TOOL,
                    {
                        "conversation_id": first["conversation_id"],
                        "in_reply_to": first["in_reply_to"],
                        "action": "question",
                        "payload": "which?",
                    },
                )
                assert not receipt.is_error
                await team.post(thread, Question("which?"))
                team.chat.send("yes", thread)
                await team.post(thread, Update("Sent to the manager."))
                assert not pending.done() and not other.done()
                team.chat.incoming.put_nowait(
                    replace(no, actor="stranger", approve=True)
                )
                team.chat.incoming.put_nowait(replace(no, card=yes.card, approve=True))
                await team.post(
                    thread, Update("This card is expired, invalid or already decided.")
                )
                team.chat.incoming.put_nowait(yes)
                await team.post(
                    thread,
                    Update("Approval recorded. Awaiting the caller's outcome."),
                )
                assert (await other).structured_content == {
                    "trace_id": team.manager.trace_id.hex,
                    "operation_id": second["operation_id"],
                    "result": "approved",
                }
                team.chat.incoming.put_nowait(no)
                await team.post(
                    thread, Update("Denial recorded. Awaiting the caller's outcome.")
                )
                assert (await pending).structured_content == {
                    "trace_id": team.manager.trace_id.hex,
                    "operation_id": first["operation_id"],
                    "result": "denied",
                }
                team.chat.incoming.put_nowait(replace(no, approve=True))
                await team.post(
                    thread, Update("This card is expired, invalid or already decided.")
                )
            team.manager.release.set()

    async def test_busy_replay_and_late_peer_do_not_cross_jobs(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        async with team.run():
            thread, wake = await team.start()
            busy = team.chat.send("busy")
            await team.post(
                busy.thread, Update(f"Already working. Reply in thread {thread}.")
            )
            await team.manager.client.delegate("peer", "review", parent=wake)
            peer = team.staff["peer"]
            work = await peer.messages.get()
            await team.manager.reply(wake, Kind.RESULT, "finished")
            await team.post(thread, Update("finished"))
            team.chat.incoming.put_nowait(busy)
            next_thread, current = await team.start()
            await peer.reply(work, Kind.RESULT, "old")
            late = await team.manager.messages.get()
            assert late.task_id == wake.task_id != current.task_id
            await team.manager.reply(current, Kind.RESULT, "fresh")
            await team.post(next_thread, Update("fresh"))

    async def test_manager_failure_releases_busy_thread(self, tmp_path: Path) -> None:
        team = Workforce(tmp_path)
        async with team.run():
            team.manager.failure = RuntimeError("private")
            root = team.chat.send("run")
            await team.manager.messages.get()
            await team.post(root.thread, Update("Work stopped (RuntimeError)."))
            team.manager.failure = None
            await team.start()

    async def test_result_beats_queued_direction_without_losing_result(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        async with team.run():
            thread, _ = await team.start()
            team.chat.confirm.clear()
            team.chat.send("one", thread)
            new = await team.manager.messages.get()
            await team.post(thread, Update("Sent to the manager."))
            team.chat.send("late", thread)
            await team.manager.reply(new, Kind.RESULT, "finished")
            team.chat.confirm.set()
            await team.post(
                thread,
                Update("Direction not applied (closed). Check the latest message."),
            )
            await team.post(thread, Update("finished"))

    async def test_peer_consumes_last_turn(self, tmp_path: Path) -> None:
        team = Workforce(tmp_path, turns=3)
        async with team.run():
            thread, opening = await team.start()
            await team.manager.client.delegate("peer", "review", parent=opening)
            await team.post(thread, Update("Work stopped (turns)."))

    async def test_peer_result_consumes_last_turn(self, tmp_path: Path) -> None:
        team = Workforce(tmp_path, turns=4)
        async with team.run():
            thread, opening = await team.start()
            await team.manager.client.delegate("peer", "review", parent=opening)
            peer = team.staff["peer"]
            await peer.reply(await peer.messages.get(), Kind.RESULT, "reviewed")
            await team.manager.messages.get()
            team.chat.send("next")
            await team.post(thread, Update("Work stopped (turns)."))

    async def test_fresh_request_replaces_retired_handles(self, tmp_path: Path) -> None:
        team = Workforce(tmp_path)
        async with team.run():
            thread, wake = await team.start()
            manager, owner = team.host.agent, team.host.requester
            await team.manager.reply(wake, Kind.RESULT, "finished")
            await team.post(thread, Update("finished"))
            await manager.stop()
            await owner.stop()
            _, fresh = await team.start()
            assert team.host.agent.launch_id != manager.launch_id
            assert team.host.requester.launch_id != owner.launch_id
            assert fresh.task_id != wake.task_id
            assert team.launches[1].config.role == team.launches[-1].config.role

    async def test_reject_observer_on_private_route(self, tmp_path: Path) -> None:
        team = Workforce(tmp_path)
        async with team.run():
            await team.start()
            with pytest.raises(ContractError, match="private manager route"):
                await team.host.mesh.spawn(
                    SpawnContract("observer", listen_to=[agent_subject("manager")]),
                    team.manager.start,
                )

    async def test_disconnected_worker_cannot_redeem_old_card(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        peer = team.staff["peer"]
        peer.release.clear()
        async with team.run():
            thread, wake = await team.start()
            await team.manager.client.delegate("peer", "review", parent=wake)
            work = await peer.messages.get()
            async with connect(peer.path) as client:
                proposal = Proposal(
                    **arguments(work),
                    action="build",
                    target="demo",
                    reason="verify release",
                )
                pending = asyncio.create_task(client.request_approval(proposal))
                approval = await card(team.chat, True)
                await client.close()
                with pytest.raises(BridgeError):
                    await pending
            peer.release.set()
            await peer.reply(work, Kind.RESULT, "disconnected")
            await team.manager.messages.get()
            team.chat.incoming.put_nowait(approval)
            await team.post(
                thread, Update("This card is expired, invalid or already decided.")
            )

    async def test_manager_retirement_invalidates_card(self, tmp_path: Path) -> None:
        team = Workforce(tmp_path)
        team.manager.release.clear()
        async with team.run():
            thread, wake = await team.start()
            async with connect(team.manager.path) as client:
                proposal = Proposal(
                    **arguments(wake), action="build", target="demo", reason="verify"
                )
                pending = asyncio.create_task(client.request_approval(proposal))
                approval = await card(team.chat, True)
                await team.host.agent.stop()
                with pytest.raises(BridgeError):
                    await pending
            await team.post(
                thread, Update("Manager connection lost. Check outstanding work.")
            )
            team.chat.incoming.put_nowait(approval)
            await team.post(
                thread, Update("This card is expired, invalid or already decided.")
            )
            team.manager.release.set()
            await team.start()
