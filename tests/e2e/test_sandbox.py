"""Exercise dedicated dispatch and cleanup over real NATS and gRPC."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentmesh.contract.protocol import FailureCode, Reason
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import (
    AgentNameInUse,
    Mesh,
    NoticeKind,
    SpawnContract,
    UnresolvedAllocation,
    open_mesh,
    presets,
)
from tests.toolkit.clock import loop_clock
from tests.toolkit.meshes import Participant
from tests.toolkit.sandboxes import compute
from tests.toolkit.servers import pinned

WORKER = SpawnContract("worker", can_talk_to=("source",))


class TestDedicatedTurns:
    async def test_one_launch_replies_twice_in_distinct_sandboxes(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            first = await source.send("worker", "first")
            second = await source.send("worker", "second")
            assert [await source.next(), await source.next()] == ["first", "second"]
            assert [
                (await source.messages.get()).in_reply_to,
                (await source.messages.get()).in_reply_to,
            ] == [first.message_id, second.message_id]
            names = [await peer.created.get(), await peer.created.get()]
            assert len(set(names)) == 2
            assert [await peer.deleted.get(), await peer.deleted.get()] == names
            await worker.stop()

    async def test_cancel_before_admission_and_ignore_delayed_cancel(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            peer.probe.clear()
            worker = await mesh.spawn(WORKER, factory)
            await source.send("worker", "cancel")
            name = await peer.created.get()
            await peer.preparing.wait()
            attempt = worker.active_turn_id
            assert await worker.cancel_turn(attempt)
            assert await peer.deleted.get() == name
            peer.probe.set()
            await source.send("worker", "keep")
            assert (await peer.started.get()).payload == '"keep"'
            assert not await worker.cancel_turn(attempt)
            assert await source.next() == "keep"
            await peer.deleted.get()
            await worker.stop()

    async def test_duplicate_cancel_joins_cleanup_before_next_turn(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            peer.finish.clear()
            peer.delete.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            await source.send("worker", "cancel")
            await peer.started.get()
            attempt = worker.active_turn_id
            await source.send("worker", "next")
            cancel = asyncio.create_task(worker.cancel_turn(attempt))
            name = await peer.stopped.get()
            again = asyncio.create_task(worker.cancel_turn(attempt))
            assert (list(peer.resources), cancel.done()) == ([name], False)
            peer.finish.set()
            peer.delete.set()
            assert await asyncio.gather(cancel, again) == [True, True]
            assert await source.next() == "next"
            await peer.deleted.get()
            await peer.deleted.get()
            await worker.stop()

    @pytest.mark.parametrize(
        "fault", ["broken", "truncated", "nonzero", "missing", "lost", "premature"]
    )
    async def test_bridge_failure_is_not_success(
        self, mesh: Mesh, tmp_path: Path, fault: str
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            peer.relay = fault
            notices = asyncio.Queue()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory, on_notice=notices.put_nowait)
            await source.send("worker", "test")
            await peer.deleted.get()
            assert ((await notices.get()).notice.kind, peer.started.qsize()) == (
                NoticeKind.TURN_FAILED,
                int(fault != "broken"),
            )
            await worker.stop()

    async def test_unconfirmed_stop_retains_launch_until_recovery(
        self, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            peer.stop_failed = True
            peer.finish.clear()
            async with open_mesh(pinned()) as mesh:
                source = Participant()
                await source.spawn(
                    mesh, "source", durable=False, can_talk_to=["worker"]
                )
                worker = await mesh.spawn(WORKER, factory)
                await source.send("worker", "cancel")
                await peer.started.get()
                with pytest.raises(UnresolvedAllocation):
                    await worker.cancel_turn(worker.active_turn_id)
                with pytest.raises(UnresolvedAllocation):
                    await worker.stop()
                assert not worker.retry_runtime()
                with pytest.raises(AgentNameInUse):
                    await mesh.spawn(WORKER, Participant().start)
                await Participant().spawn(mesh, "other", durable=False)
            peer.stop_failed = False
            await factory.reconcile(WORKER.name)
            assert peer.resources == {}

    async def test_durable_retry_allocates_after_cancel_and_reuses_delivery(
        self, tmp_path: Path
    ) -> None:
        async with (
            compute(tmp_path) as (peer, factory),
            open_mesh(
                pinned(jetstream=True), settings=SidecarSettings(retry_delays=(0.02,))
            ) as mesh,
        ):
            peer.finish.clear()
            source = Participant()
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            worker = await mesh.spawn(
                SpawnContract("worker", durable=True, can_talk_to=["source"]), factory
            )
            receipt = await source.send("worker", "repeat")
            first = await peer.started.get()
            original = worker.active_turn_id
            assert await worker.cancel_turn(original)
            second = await peer.started.get()
            assert worker.active_turn_id != original
            assert not await worker.cancel_turn(original)
            peer.finish.set()
            assert (
                first.delivery.message_id,
                second.delivery.message_id,
                second.delivery.delivery_attempt,
                await source.next(),
            ) == (receipt.message_id, receipt.message_id, 2, "repeat")
            await peer.deleted.get()
            await peer.deleted.get()
            await worker.stop()

    async def test_wait_management_stale_parent_and_denied_route_preserve_reply(
        self, mesh: Mesh, tmp_path: Path
    ) -> None:
        async with compute(tmp_path) as (peer, factory):
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            peer.relay = "restricted"
            worker = await mesh.spawn(WORKER, factory)
            await source.send(
                "worker", "allowed", delegates={"worker": presets.request_reply()}
            )
            assert await source.next() == "allowed"
            await peer.deleted.get()
            wait, manage, stale, denied = peer.restrictions
            assert [(r.id, r.code) for r in (wait, manage, stale)] == [
                (2, FailureCode.INVALID_REQUEST),
                (3, FailureCode.INVALID_REQUEST),
                (4, FailureCode.INVALID_REQUEST),
            ]
            assert denied.receipt.code == Reason.PERMISSION
            await worker.stop()

    async def test_setup_timeout_withdraws_unclaimed_head(self, tmp_path: Path) -> None:
        settings = SidecarSettings(turn_timeout=5)
        async with (
            compute(tmp_path) as (peer, factory),
            open_mesh(pinned(), settings=settings) as mesh,
        ):
            peer.probe.clear()
            source = Participant()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            worker = await mesh.spawn(WORKER, factory)
            with loop_clock() as clock:
                await source.send("worker", "expired")
                await peer.preparing.wait()
                clock.advance(settings.turn_timeout)
                await peer.deleted.get()
            peer.probe.set()
            await source.send("worker", "next")
            assert (await source.next(), peer.started.qsize()) == ("next", 1)
            await worker.stop()
