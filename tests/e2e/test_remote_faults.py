"""Recover interrupted native approval exchanges without replaying the operation."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentmesh.spawner import Kind, RemoteUnavailable, serve_worker
from agentmesh.steering.chat import Update
from tests.toolkit.chat import Workforce
from tests.toolkit.faults import Loss, Relay, interrupt, restart, split
from tests.toolkit.hub import PEER, ROUTE


class TestRemoteFaults:
    async def test_missing_final_confirmation_declines_even_after_restart(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        relay = Relay(Loss.CONFIRMATION)
        async with asyncio.timeout(25), split(tmp_path, relay) as (owner, worker):
            row = await interrupt(team, owner, worker, relay)
            await team.post(
                row.address.thread,
                Update(
                    f"{row.outcome.evidence.operation} · Decision approved. Worker receipt unknown. File effect unknown."
                ),
            )
            await restart(team, owner, worker)
            assert team.chat.posts.empty()
            workspace = team.configs.config("peer").workspace
            assert (workspace / "decisions").read_text() == "decline\n"
            assert not (workspace / "sample.txt").exists()

    @pytest.mark.parametrize(
        ("loss", "receipt"), [(Loss.RECEIPT, "unknown"), (Loss.EFFECT, "confirmed")]
    )
    async def test_missing_report_is_settled_on_restart_without_reexecution(
        self, tmp_path: Path, loss: Loss, receipt: str
    ) -> None:
        team = Workforce(tmp_path)
        relay = Relay(loss)
        async with asyncio.timeout(30), split(tmp_path, relay) as (owner, worker):
            row = await interrupt(team, owner, worker, relay)
            operation = row.outcome.evidence.operation
            await team.post(
                row.address.thread,
                Update(
                    f"{operation} · Decision approved. Worker receipt {receipt}. File effect unknown."
                ),
            )
            await restart(team, owner, worker)
            await team.post(
                row.address.thread,
                Update(
                    f"{operation} · Decision approved. Worker receipt confirmed. File effect created."
                ),
            )
            assert team.chat.posts.empty()
            workspace = team.configs.config("peer").workspace
            assert (workspace / "decisions").read_text() == "accept\n"
            assert (workspace / "sample.txt").read_bytes() == b"hello\n"

    @pytest.mark.parametrize("finalize", [False, True])
    async def test_lost_reply_result_cannot_complete_the_turn(
        self, tmp_path: Path, finalize: bool
    ) -> None:
        team = Workforce(tmp_path)
        worker = team.staff["peer"]
        worker.release.clear()
        relay = Relay(Loss.REPLY)
        async with (
            asyncio.timeout(25),
            split(tmp_path, relay) as (a, b),
            asyncio.TaskGroup() as services,
            team.configured(team.chat, "owner", local=False) as host,
        ):
            services.create_task(serve_worker(b, "owner", ROUTE, worker.start))
            proxy = await host.team.attach_remote(a, "owner", PEER, ROUTE)
            async with asyncio.TaskGroup() as jobs:
                jobs.create_task(host.run())
                thread, parent = await team.start()
                await team.manager.client.delegate("peer", "check", parent=parent)
                wake = await worker.messages.get()
                reply = jobs.create_task(worker.reply(wake, Kind.RESULT, "done"))
                await relay.dropped.wait()
                assert (
                    await team.manager.messages.get()
                ).in_reply_to == wake.message_id
                reply.cancel()
                if finalize:
                    await team.manager.reply(parent, Kind.RESULT, "success")
                else:
                    worker.release.set()
                    with pytest.raises(RemoteUnavailable):
                        await host.team.wait_remote(proxy, wake.message_id)
                await team.post(
                    thread, Update("Remote work unconfirmed. Check outstanding work.")
                )
                team.chat.incoming.put_nowait(None)
