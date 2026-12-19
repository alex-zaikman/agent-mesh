"""Keep concurrent remote requests bound to their original Slack cards."""

from __future__ import annotations

import asyncio
from pathlib import Path

from agentmesh.contract.approval import APPROVAL_TOOL, Verdict
from agentmesh.spawner import Kind, serve_worker
from agentmesh.steering.slack import Button
from tests.toolkit.chat import Workforce, arguments, shim
from tests.toolkit.hub import PEER, ROUTE, hub
from tests.toolkit.slack import SlackPeer


class TestRemoteSlack:
    async def test_reverse_decisions_reach_only_the_matching_caller(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        slack = SlackPeer()
        worker = team.staff[PEER.name]
        worker.release.clear()
        async with (
            asyncio.timeout(30),
            hub(tmp_path) as (a, b),
            slack.server,
            slack.client() as chat,
            asyncio.TaskGroup() as services,
            team.configured(chat, chat.owner, local=False) as host,
        ):
            slack.ws = await slack.sessions.get()
            services.create_task(serve_worker(b, chat.owner, ROUTE, worker.start))
            await host.team.attach_remote(a, chat.owner, PEER, ROUTE)
            async with asyncio.TaskGroup() as jobs:
                running = jobs.create_task(host.run())
                thread = f"{slack.opened_at:.9f}"
                await slack.message(ts=thread)
                opening = await team.manager.messages.get()
                await team.manager.client.delegate(PEER.name, "check", parent=opening)
                wake = await worker.messages.get()
                first = dict(
                    **arguments(wake), action="inspect", target="build", reason="review"
                )
                second = dict(
                    **arguments(wake), action="inspect", target="logs", reason="review"
                )
                async with (
                    shim(worker) as one,
                    shim(worker) as two,
                    asyncio.TaskGroup() as calls,
                ):
                    build = calls.create_task(one.call_tool(APPROVAL_TOOL, first))
                    build_card = await slack.card(thread, "build")
                    logs = calls.create_task(two.call_tool(APPROVAL_TOOL, second))
                    logs_card = await slack.card(thread, "logs")
                    # The next serialized post confirms both card responses arrived.
                    await team.manager.reply(opening, Kind.UPDATE, "reviewing")
                    await slack.expect(thread, "reviewing")
                    await slack.click(*build_card, actor="stranger", action=Button.DENY)
                    await slack.click(build_card[0], logs_card[1])
                    await slack.click(*logs_card, action=Button.DENY)
                    await slack.expect(
                        thread, "Denial recorded. Awaiting the caller's outcome."
                    )
                    assert (await logs).structured_content == {
                        "trace_id": worker.trace_id.hex,
                        "operation_id": second["operation_id"],
                        "result": Verdict.DENIED,
                    }
                    await slack.expect(
                        thread,
                        f"{second['operation_id']} · Decision denied. Worker receipt confirmed.",
                    )
                    assert not build.done()
                    await slack.click(*build_card)
                    await slack.expect(
                        thread, "Approval recorded. Awaiting the caller's outcome."
                    )
                    assert (await build).structured_content == {
                        "trace_id": worker.trace_id.hex,
                        "operation_id": first["operation_id"],
                        "result": Verdict.APPROVED,
                    }
                    await slack.expect(
                        thread,
                        f"{first['operation_id']} · Decision approved. Worker receipt confirmed.",
                    )
                await worker.reply(wake, Kind.RESULT, "checked")
                worker.release.set()
                result = await team.manager.messages.get()
                assert result.in_reply_to == wake.message_id
                await team.manager.reply(opening, Kind.RESULT, "done")
                await slack.expect(thread, "done")
                running.cancel()
