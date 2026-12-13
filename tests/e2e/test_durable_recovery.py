"""Recover from lost workers and full storage without discarding pending jobs."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from agentmesh.bridge.errors import RemoteFailure
from agentmesh.bus.consumers import Consumer, add_consumer
from agentmesh.bus.errors import Rejected, Timeout
from agentmesh.bus.streams import ensure_stream, publish
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES, encode_envelope
from agentmesh.contract.protocol import MAX_FRAME_BYTES, DurableDelivery, FailureCode
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import MESH_STREAM
from agentmesh.logs.context import current_delivery
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.settings.wire import WireSettings
from agentmesh.sidecar.tasks import Tasks
from agentmesh.spawner import NoticeKind, open_mesh, presets
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.clock import loop_clock
from tests.toolkit.conversations import SOURCE, opening
from tests.toolkit.meshes import Participant
from tests.toolkit.messages import an_envelope
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.sidecars import pooled_attempt, wire_peer
from tests.toolkit.streams import OpenJetStream, issued_connection


class TestRecovery:
    async def test_delayed_pool_attempt_cannot_ack_a_newer_workers_retry(
        self, jetstream: OpenJetStream, owner: Tasks
    ) -> None:
        route, pool = "jobs.run", "pool"
        settings = SidecarSettings(ack_wait=0.3, retry_delays=(0.01,))
        source = SpawnContract(SOURCE.name, can_talk_to=[route])
        early, late = [
            SpawnContract(name, durable=True, listen_to=[route], queue_group=pool)
            for name in ("early", "late")
        ]
        async with jetstream() as bus:
            await ensure_stream(
                bus, ["jobs"], settings.stream_max_bytes, timeout=HUNG_TEST_GUARD
            )
            consumer = await add_consumer(
                bus,
                MESH_STREAM,
                pool,
                route,
                ack_wait=settings.ack_wait,
                max_deliver=settings.max_deliver,
                timeout=HUNG_TEST_GUARD,
            )
            root = opening().model_copy(update={"target": route})
            reserved = await owner.reserve(root, source, lambda: True)
            await publish(bus, route, reserved.payload, timeout=HUNG_TEST_GUARD)
            delayed = await consumer.next(HUNG_TEST_GUARD)
            current = await consumer.next(HUNG_TEST_GUARD)
            assert (delayed.attempt, current.attempt) == (1, 2)
            async with pooled_attempt(bus, owner, late, current, settings) as active:
                assert active.delivery_attempt == 2
                async with pooled_attempt(
                    bus, owner, early, delayed, settings
                ) as stale:
                    assert stale is None
            retry = await consumer.next(HUNG_TEST_GUARD)
            assert (retry.sequence, retry.attempt) == (current.sequence, 3)

    async def test_delivery_in_transit_survives_the_broker_pull_deadline(
        self, broker_relay: BrokerRelay
    ) -> None:
        source, worker = Participant(), Participant()
        settings = SidecarSettings(max_deliver=1)
        async with open_mesh(pinned(jetstream=True), settings=settings) as mesh:
            await source.spawn(mesh, "source", durable=False, can_talk_to=["worker"])
            await worker.spawn(mesh, "worker")
            with loop_clock() as clock:
                broker_relay.release.clear()
                await source.send("worker", "in transit")
                await broker_relay.held.wait()
                clock.advance(1)
                await source.send("worker", "next")
                broker_relay.release.set()
                assert await worker.next() == "in transit"
                assert await worker.next() == "next"

    async def test_failed_final_turn_reports_exhaustion_despite_lost_progress_reply(
        self, broker_relay: BrokerRelay
    ) -> None:
        fail = asyncio.Event()

        async def handle(text: str) -> None:
            if text == "last":
                await fail.wait()
                raise ValueError("failed on final attempt")

        worker = Participant(handle)
        settings = SidecarSettings(max_deliver=1, ack_wait=0.6)
        async with open_mesh(pinned(jetstream=True), settings=settings) as mesh:
            await worker.spawn(mesh, "worker", can_talk_to=["worker"])
            receipt = await worker.send("worker", "last")
            assert await worker.next() == "last"
            await broker_relay.lose_next_response().wait()
            fail.set()
            await worker.send("worker", "next")
            assert await worker.next() == "next"
            assert (await worker.notices.get()).notice.kind == NoticeKind.TURN_FAILED
            exhausted = worker.notices.get_nowait().notice
            assert exhausted.kind == NoticeKind.EXHAUSTED
            assert exhausted.envelope_id == receipt.message_id

    async def test_return_after_deadline_before_timer_callback_is_retried(self) -> None:
        settings = SidecarSettings(turn_timeout=1, retry_delays=(0.01,))
        with loop_clock() as clock:

            async def finish_late(text: str) -> None:
                if current_delivery().delivery_attempt == 1:
                    clock.advance(settings.turn_timeout)

            worker = Participant(finish_late)
            async with open_mesh(pinned(jetstream=True), settings=settings) as mesh:
                await worker.spawn(mesh, "worker", can_talk_to=["worker"])
                await worker.send("worker", "late")
                assert (
                    await worker.notices.get()
                ).notice.kind == NoticeKind.TURN_INTERRUPTED
                assert [await worker.next(), await worker.next()] == ["late", "late"]

    async def test_failed_sends_inside_turns_exhaust_without_evicting_inputs(
        self, tmp_path: Path
    ) -> None:
        config = pinned(jetstream=True, store_dir=tmp_path)
        settings = SidecarSettings(
            stream_max_bytes=MAX_FRAME_BYTES, max_deliver=2, retry_delays=(0.01,)
        )
        large = "x" * 400_000

        async def send_from_turn(text: str) -> None:
            await worker.delegate(
                current_delivery(),
                "worker",
                large,
                operation_id=current_delivery().message_id,
            )

        worker, source = Participant(send_from_turn), Participant()
        async with open_mesh(config, settings=settings) as mesh:
            agent = await worker.spawn(mesh, "worker")
            await agent.stop()
            await source.spawn(mesh, "sender", can_talk_to=["worker"])
            inputs = [
                await source.send(
                    "worker", large, delegates={"worker": presets.notification()}
                )
                for _ in range(2)
            ]
            await worker.spawn(mesh, "worker", can_talk_to=["worker"])
            notices = [(await worker.notices.get()).notice for _ in range(8)]
            assert [event.kind for event in notices].count(NoticeKind.STORAGE_FULL) == 2
            assert {
                event.envelope_id
                for event in notices
                if event.kind == NoticeKind.EXHAUSTED
            } == {job.message_id for job in inputs}

        larger = settings.model_copy(update={"stream_max_bytes": MAX_FRAME_BYTES * 2})
        async with open_mesh(config, settings=larger) as mesh:
            recovered = Participant()
            await recovered.spawn(mesh, "worker", can_talk_to=["worker"])
            await recovered.send("worker", "new")
            assert await recovered.next() == "new"

    async def test_lost_ack_response_never_republishes_a_completed_turn(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        broker_relay: BrokerRelay,
    ) -> None:
        monkeypatch.setenv(WireSettings.env_var("io_timeout"), "0.5")
        armed = asyncio.Queue()
        published = asyncio.Event()

        async def handle(text: str) -> None:
            if text == "one":
                await published.wait()
                armed.put_nowait(broker_relay.lose_next_response())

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
            watching = await observer.spawn(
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
            await watching.stop()
            with pytest.raises(RemoteFailure) as unobserved:
                await source.send("worker", "d" + large)
            assert unobserved.value.code == FailureCode.STORAGE_REFUSED
        larger = SidecarSettings(stream_max_bytes=2 * MAX_FRAME_BYTES)
        async with open_mesh(config, settings=larger) as mesh:
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            for prefix, refusal in (("c", error.value), ("d", unobserved.value)):
                with pytest.raises(RemoteFailure) as replay:
                    await source.send(
                        "worker", prefix + large, operation_id=refusal.operation_id
                    )
                assert (replay.value.code, replay.value.message_id) == (
                    FailureCode.STORAGE_REFUSED,
                    refusal.message_id,
                )
            await source.send("worker", "new")
            await worker.spawn(mesh, "worker")
            assert [await worker.next() for _ in range(3)] == [
                "a" + large,
                "b" + large,
                "new",
            ]

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("max_deliver", 1),
            ("stream_max_bytes", MAX_FRAME_BYTES),
            ("durable_roots", ("agent", "jobs")),
        ],
        ids=["fewer-attempts", "less-storage", "different-subjects"],
    )
    async def test_failed_reconfiguration_leaves_pending_work_for_compatible_rejoin(
        self, tmp_path: Path, field: str, value: int | tuple[str, ...]
    ) -> None:
        config = pinned(jetstream=True, store_dir=tmp_path)
        worker, source = Participant(), Participant()
        async with open_mesh(config) as mesh:
            handle = await worker.spawn(mesh, "worker")
            await handle.stop()
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            await source.send("worker", "pending")
        settings = SidecarSettings(**{field: value})
        async with open_mesh(config, settings=settings) as mesh:
            with pytest.raises(Rejected, match=field):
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

    async def test_disconnected_waiter_returns_unread_work_to_the_handler(self) -> None:
        attempts = asyncio.Queue()

        async def handle(text: str) -> None:
            attempts.put_nowait(current_delivery())

        worker, source = Participant(handle), Participant()
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(
                pinned(jetstream=True), settings=SidecarSettings(ack_wait=0.4)
            ) as mesh,
        ):
            await worker.spawn(mesh, "worker")
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            async with wire_peer(worker.path) as peer:
                await peer.start_wait(timeout=10)
                with peer.pause_reads() as readable:
                    receipt = await source.send(
                        "worker", "x" * (MAX_ENVELOPE_BYTES - 1024)
                    )
                    await readable.wait()
                    peer.writer.transport.abort()
            retry = await attempts.get()
            assert retry.message_id == receipt.message_id
            assert retry.delivery_attempt == 2
            following = await source.send("worker", "next")
            assert (await attempts.get()).message_id == following.message_id

    async def test_invalid_reply_reference_does_not_block_the_next_job(self) -> None:
        worker, source = Participant(), Participant()
        async with open_mesh(pinned(jetstream=True)) as mesh:
            await worker.spawn(mesh, "worker")
            await source.spawn(mesh, "source", can_talk_to=["worker"])
            invalid = an_envelope(
                sender="source", target="agent.worker", payload='"bad"'
            )
            async with issued_connection(mesh, "source") as connection:
                await publish(
                    connection,
                    invalid.target,
                    encode_envelope(invalid),
                    in_reply_to="invalid-id",
                    timeout=HUNG_TEST_GUARD,
                )
            await source.send("worker", "valid")
            assert await worker.next() == "valid"

    async def test_lost_heartbeat_confirmation_leaves_work_available_for_retry(
        self, broker_relay: BrokerRelay
    ) -> None:
        attempts = asyncio.Queue()
        release = asyncio.Event()

        async def handle(text: str) -> None:
            attempts.put_nowait(current_delivery())
            await release.wait()

        worker = Participant(handle)
        settings = SidecarSettings(ack_wait=0.6, max_deliver=2)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            open_mesh(pinned(jetstream=True), settings=settings) as mesh,
        ):
            await worker.spawn(mesh, "worker", can_talk_to=["worker"])
            receipt = await worker.send("worker", "job")
            first = await attempts.get()
            await broker_relay.lose_next_response().wait()
            release.set()
            retry = await attempts.get()
            assert first.message_id == retry.message_id == receipt.message_id
            assert (first.delivery_attempt, retry.delivery_attempt) == (1, 2)
