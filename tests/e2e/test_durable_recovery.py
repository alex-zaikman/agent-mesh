"""Recover from lost workers and full storage without discarding pending jobs."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentmesh.bridge.errors import RemoteFailure
from agentmesh.bus.consumers import Consumer
from agentmesh.bus.errors import Rejected, Timeout
from agentmesh.bus.streams import publish
from agentmesh.contract.protocol import MAX_FRAME_BYTES, DurableDelivery, FailureCode
from agentmesh.contract.subjects import MESH_STREAM
from agentmesh.logs.context import current_delivery
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.settings.wire import WireSettings
from agentmesh.spawner import NoticeKind, open_mesh
from agentmesh.spawner import mesh as mesh_module
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.sidecars import wire_peer
from tests.toolkit.streams import issued_connection


class TestRecovery:
    async def test_lost_ack_response_never_republishes_a_completed_turn(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        relay = BrokerRelay()
        monkeypatch.setattr(mesh_module, "local_server", relay.open)
        monkeypatch.setenv(WireSettings.env_var("io_timeout"), "0.5")
        armed = asyncio.Queue()
        published = asyncio.Event()

        async def handle(text: str) -> None:
            if text == "one":
                await published.wait()
                armed.put_nowait(relay.lose_next_response())

        worker = Participant(handle)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True)) as mesh,
        ):
            await worker.spawn(mesh, "worker", can_talk_to=["worker"])
            await worker.send("worker", "one")
            published.set()
            lost = await armed.get()
            await lost.wait()
            await worker.send("worker", "two")
            assert [await worker.next(), await worker.next()] == ["one", "two"]
            assert "Settlement uncertain" in caplog.text

    async def test_turn_timeout_retries_without_a_waiter_holding_the_worker(
        self,
    ) -> None:
        attempts = asyncio.Queue()

        async def handle(text: str) -> None:
            delivery = current_delivery()
            attempts.put_nowait(delivery)
            if delivery.delivery_attempt == 1:
                await asyncio.Event().wait()

        worker = Participant(handle)
        settings = SidecarSettings(turn_timeout=0.2, ack_wait=0.5, retry_delays=(0.05,))
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True), settings=settings) as mesh,
        ):
            await worker.spawn(mesh, "worker", can_talk_to=["worker"])
            receipt = await worker.send("worker", "timeout")
            assert (await attempts.get()).delivery_attempt == 1
            assert (
                await worker.notices.get()
            ).notice.kind == NoticeKind.TURN_INTERRUPTED
            retry = await attempts.get()
            assert retry.message_id == receipt.message_id
            assert retry.delivery_attempt == 2

    async def test_full_storage_preserves_pending_work_and_reports_possible_core_delivery(
        self, tmp_path: Path
    ) -> None:
        config = pinned(jetstream=True, store_dir=tmp_path)
        settings = SidecarSettings(stream_max_bytes=MAX_FRAME_BYTES)
        source, worker, observer = Participant(), Participant(), Participant()
        large = "x" * 400_000
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(config, settings=settings) as mesh,
        ):
            handle = await worker.spawn(mesh, "worker")
            await handle.stop()
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            await observer.spawn(
                mesh, "observer", durable=False, listen_to=["agent.worker"]
            )
            for index in ("a", "b"):
                await source.send("worker", index + large)
                assert await observer.next() == index + large
            with pytest.raises(RemoteFailure) as error:
                await source.send("worker", "c" + large)
            assert error.value.code == FailureCode.STORAGE_REFUSED
            assert await observer.next() == "c" + large
            notice = (await source.notices.get()).notice
            assert notice.kind == NoticeKind.STORAGE_FULL
            assert notice.envelope_id == error.value.message_id
            assert notice.limit == settings.stream_max_bytes
        larger = SidecarSettings(stream_max_bytes=2 * MAX_FRAME_BYTES)
        async with open_mesh(config, settings=larger) as mesh:
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            await source.send("worker", "new")
            await worker.spawn(mesh, "worker")
            assert [await worker.next() for _ in range(3)] == [
                "a" + large,
                "b" + large,
                "new",
            ]

    async def test_failed_reconfiguration_leaves_pending_work_for_compatible_rejoin(
        self, tmp_path: Path
    ) -> None:
        config = pinned(jetstream=True, store_dir=tmp_path)
        worker, source = Participant(), Participant()
        async with open_mesh(config) as mesh:
            handle = await worker.spawn(mesh, "worker")
            await handle.stop()
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            await source.send("worker", "pending")
        async with open_mesh(config, settings=SidecarSettings(max_deliver=1)) as mesh:
            with pytest.raises(Rejected, match="max_deliver"):
                await worker.spawn(mesh, "worker")
        async with open_mesh(
            config, settings=SidecarSettings(max_deliver=6, ack_wait=3)
        ) as mesh:
            await worker.spawn(mesh, "worker")
            assert await worker.next() == "pending"

    async def test_stop_releases_an_unfinished_turn_for_redelivery(self) -> None:
        release = asyncio.Event()
        attempts = asyncio.Queue()

        async def handle(text: str) -> None:
            attempts.put_nowait(current_delivery())
            await release.wait()

        worker, source = Participant(handle), Participant()
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(
                pinned(jetstream=True), settings=SidecarSettings(ack_wait=0.3)
            ) as mesh,
        ):
            agent = await worker.spawn(mesh, "worker")
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            receipt = await source.send("worker", "interrupted")
            assert (await attempts.get()).delivery_attempt == 1
            await agent.stop()
            release.set()
            await worker.spawn(mesh, "worker")
            second = await attempts.get()
            assert second.delivery_attempt == 2
            assert second.message_id == receipt.message_id

    async def test_idle_handoff_acknowledges_only_the_selected_message(self) -> None:
        worker, source = Participant(), Participant()
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True)) as mesh,
        ):
            await worker.spawn(mesh, "worker")
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            async with wire_peer(worker.path) as peer:
                await peer.start_wait(timeout=10)
                receipt = await source.send("worker", "direct")
                delivery = await peer.reply()
                assert isinstance(delivery, DurableDelivery)
                assert delivery.message.id == receipt.message_id
                assert delivery.message.delivery_attempt == 1
            await source.send("worker", "subsequent")
            assert await worker.next() == "subsequent"

    async def test_wrong_pool_cannot_pull_and_bad_envelope_does_not_block_work(
        self,
    ) -> None:
        settings = SidecarSettings(durable_roots=("agent", "jobs"))
        reader, other, source = Participant(), Participant(), Participant()
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True), settings=settings) as mesh,
        ):
            agent = await reader.spawn(
                mesh, "reader", listen_to=["jobs.a"], queue_group="first"
            )
            await agent.stop()
            await other.spawn(mesh, "other", listen_to=["jobs.b"], queue_group="second")
            await source.spawn(mesh, "source", can_talk_to=["jobs.a"])
            async with issued_connection(mesh, "source") as publisher:
                await publish(publisher, "jobs.a", b"malformed", timeout=2)
            await source.send("jobs.a", "retained")
            async with issued_connection(mesh, "other") as connection:
                with pytest.raises(Timeout):
                    await Consumer(connection, MESH_STREAM, "first").next(0.25)
            await reader.spawn(
                mesh, "reader", listen_to=["jobs.a"], queue_group="first"
            )
            assert await reader.next() == "retained"
