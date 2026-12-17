"""A direct relay loses its active turn when either endpoint dies."""

from __future__ import annotations

import asyncio
import signal
from pathlib import Path

import pytest

from agentmesh.contract.remote import Outcome
from agentmesh.database.evidence import Ledger
from agentmesh.spawner import Kind, serve_worker
from agentmesh.spawner.manager import REMOTE_UNCONFIRMED
from agentmesh.spawner.remote import binding
from agentmesh.steering.chat import Update
from tests.toolkit.chat import Participant, Workforce
from tests.toolkit.faults import Loss, Relay, restart, split
from tests.toolkit.filepeer import INTERRUPT_BEFORE_COMPLETION
from tests.toolkit.hub import PEER, ROUTE, hub
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.remote_process import (
    assert_unknown_effect,
    crash_file_worker,
    endpoint,
)


class TestRemoteProcess:
    async def test_dead_worker_is_replaced_without_replaying_its_turn(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        worker = team.staff[PEER.name]
        worker.release.clear()
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            hub(tmp_path) as (a, b),
            asyncio.TaskGroup() as services,
            team.configured(team.chat, "owner", local=False) as host,
            endpoint(b, "worker") as process,
        ):
            proxy = await host.team.attach_remote(a, "owner", PEER, ROUTE)
            async with asyncio.TaskGroup() as jobs:
                jobs.create_task(host.run())
                thread, opening = await team.start()
                sent = await team.manager.client.delegate(
                    PEER.name, "old", parent=opening
                )
                assert process.stdout
                assert (await process.stdout.readline()).decode().strip() == str(
                    sent.message_id
                )
                process.kill()
                assert await process.wait() == -signal.SIGKILL
                await team.post(thread, Update(REMOTE_UNCONFIRMED))
                await proxy.stop()

                services.create_task(serve_worker(b, "owner", ROUTE, worker.start))
                replacement = await host.team.attach_remote(a, "owner", PEER, ROUTE)
                assert replacement.launch_id != proxy.launch_id
                fresh, parent = await team.start()
                await team.manager.client.delegate(PEER.name, "fresh", parent=parent)
                wake = await worker.messages.get()
                assert (wake.task_id, await worker.turns.get()) == (
                    parent.task_id,
                    "fresh",
                )
                await worker.reply(wake, Kind.RESULT, "verified")
                worker.release.set()
                assert (
                    await team.manager.messages.get()
                ).in_reply_to == wake.message_id
                await team.manager.reply(parent, Kind.RESULT, "done")
                await team.post(fresh, Update("done"))
                team.chat.incoming.put_nowait(None)

    async def test_dead_owner_releases_the_workers_active_socket(
        self, tmp_path: Path
    ) -> None:
        worker = Participant()
        worker.release.clear()
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            hub(tmp_path) as (a, b),
            endpoint(a, "owner") as process,
            asyncio.TaskGroup() as services,
        ):
            service = services.create_task(
                serve_worker(b, "owner", ROUTE, worker.start)
            )
            assert await worker.turns.get() == "in progress"
            assert worker.path.is_socket()
            process.kill()
            assert await process.wait() == -signal.SIGKILL
            await service
            assert not worker.path.exists()

    async def test_crash_after_claim_does_not_submit_a_decision_on_restart(
        self, tmp_path: Path
    ) -> None:
        team = Workforce(tmp_path)
        relay = Relay(Loss.CONFIRMATION)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            split(tmp_path, relay) as (owner, worker),
        ):
            row = await crash_file_worker(team, owner, worker, relay)
            identity = row.outcome.evidence
            assert worker.state_dir
            ledger = Ledger(
                worker.state_dir, worker.host, worker.peer, binding("owner", ROUTE)
            )
            (claim,) = await ledger.read(identity)
            assert (
                claim.outcome
                == row.outcome
                == Outcome(evidence=identity, received=False, effect=None)
            )
            await restart(team, owner, worker)
            assert team.chat.posts.empty()
            workspace = team.configs.config(PEER.name).workspace
            assert not (workspace / "decisions").exists()
            assert not (workspace / "sample.txt").exists()

    @pytest.mark.parametrize("loss", [Loss.RECEIPT, Loss.EFFECT])
    async def test_file_without_completion_evidence_remains_unknown(
        self, tmp_path: Path, loss: Loss
    ) -> None:
        team = Workforce(tmp_path)
        workspace = team.configs.config(PEER.name).workspace
        workspace.mkdir(parents=True, exist_ok=True)
        (workspace / INTERRUPT_BEFORE_COMPLETION).touch()
        relay = Relay(loss)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            split(tmp_path, relay) as (owner, worker),
        ):
            row = await crash_file_worker(team, owner, worker, relay)
            assert row.outcome.effect is None
            await restart(team, owner, worker)
            assert_unknown_effect(team, row)
            assert (workspace / "decisions").read_text() == "accept\n"
            assert (workspace / "sample.txt").read_bytes() == b"hello\n"

    @pytest.mark.parametrize(
        ("loss", "received"), [(Loss.EFFECT, True), (Loss.RECEIPT, False)]
    )
    async def test_crash_after_creation_recovers_the_effect_without_replay(
        self, tmp_path: Path, loss: Loss, received: bool
    ) -> None:
        team = Workforce(tmp_path)
        relay = Relay(loss)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            split(tmp_path, relay) as (owner, worker),
        ):
            row = await crash_file_worker(team, owner, worker, relay)
            identity = row.outcome.evidence
            assert row.outcome == Outcome(
                evidence=identity, received=received, effect=None
            )
            await restart(team, owner, worker)
            await team.post(
                row.address.thread,
                Update(
                    f"{identity.operation} · Decision approved. Worker receipt confirmed. File effect created."
                ),
            )
            assert team.chat.posts.empty()
            workspace = team.configs.config(PEER.name).workspace
            assert (workspace / "decisions").read_text() == "accept\n"
            assert (workspace / "sample.txt").read_bytes() == b"hello\n"
