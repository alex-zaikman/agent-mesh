"""Keep observed broker outcomes when a disconnected caller is waiting to record them."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import AbstractContextManager, AsyncExitStack, nullcontext
from pathlib import Path

import pytest

from tachles.bridge.errors import SendUnconfirmed
from tachles.bus.errors import Timeout
from tachles.bus.streams import Discard, add_stream, publish
from tachles.contract.conversation import Budget
from tachles.contract.protocol import Failure, FailureCode, Reason, StorageRefused
from tachles.contract.subjects import MESH_STREAM
from tachles.database.tasks import JournalUnavailable
from tachles.sidecar.tasks import open_tasks
from tachles.spawner import open_mesh
from tests.toolkit.clock import EpochClock
from tests.toolkit.conversations import (
    SOURCE,
    WORKER,
    assert_refused,
    opening,
    refuse_journal_updates,
    reserve,
)
from tests.toolkit.journal import (
    cancel_at_commit,
    cancel_waiter,
    disk,
    lost_ack,
    publishing_link,
)
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.streams import OpenJetStream


class TestPublicationRecovery:
    async def test_cancelled_shutdown_flushes_every_known_receipt(
        self, tmp_path: Path
    ) -> None:
        async with AsyncExitStack() as stack:
            owner = await stack.enter_async_context(open_tasks(tmp_path))
            requests = [opening(), opening()]
            messages = [await reserve(owner, request) for request in requests]
            with refuse_journal_updates(tmp_path):
                for request, message in zip(requests, messages, strict=True):
                    with pytest.raises(JournalUnavailable):
                        await owner.confirm(message, request, SOURCE, False)
            with pytest.raises(asyncio.CancelledError):
                await cancel_at_commit(owner, stack.aclose())
        async with open_tasks(tmp_path) as reader:
            for request, message in zip(requests, messages, strict=True):
                replay = await reader.reserve(request, SOURCE, lambda: True)
                assert replay.receipt.message_id == message.id

    async def test_mesh_cancellation_survives_a_failed_final_flush(
        self, tmp_path: Path
    ) -> None:
        pending = asyncio.Event()

        async def own_mesh() -> None:
            async with (
                AsyncExitStack() as faults,
                open_mesh(pinned(jetstream=True, store_dir=tmp_path)) as mesh,
            ):
                sender = Participant()
                await sender.spawn(mesh, "sender", can_talk_to=["worker"])
                faults.enter_context(refuse_journal_updates(tmp_path))
                with pytest.raises(SendUnconfirmed):
                    await sender.send("worker", "payload")
                pending.set()
                await asyncio.Event().wait()

        async with asyncio.timeout(HUNG_TEST_GUARD), asyncio.TaskGroup() as group:
            caller = group.create_task(own_mesh())
            await pending.wait()
            caller.cancel("caller stopped")
            with pytest.raises(asyncio.CancelledError, match="caller stopped"):
                await caller

    async def test_failed_expiry_refusal_reports_storage_failure(
        self, tmp_path: Path, jetstream: OpenJetStream
    ) -> None:
        clock = EpochClock(1)
        async with open_tasks(tmp_path, clock=clock) as owner, jetstream() as bus:
            link = publishing_link(owner, bus)
            request = opening(Budget(timeout=1))
            await link.send(request)
            clock.advance(request.budget.timeout)
            with lost_ack(owner, offline=True, commit=False):
                first = await link.send(request)
                retry = await link.send(request)
            assert isinstance(first, Failure)
            assert first.code == FailureCode.INTERNAL
            assert retry == first
            assert_refused((await link.send(request)).receipt, Reason.EXPIRED)

    async def test_unsettled_confirmation_stays_unconfirmed_until_readback(
        self, tmp_path: Path, jetstream: OpenJetStream
    ) -> None:
        async with open_tasks(tmp_path) as owner, jetstream() as bus:
            link = publishing_link(owner, bus)
            request = opening()
            seen = await bus.subscribe(WORKER.subject)
            with lost_ack(owner, number=2, offline=True):
                with pytest.raises(SendUnconfirmed):
                    await link.send(request)
                with pytest.raises(SendUnconfirmed):
                    await link.send(request)
            sent = await link.send(request)
            assert sent.receipt.operation_id == request.operation_id
            await seen.next(HUNG_TEST_GUARD)
            await bus.flush()
            with pytest.raises(Timeout):
                await seen.next(0)

    async def test_disconnect_after_flush_keeps_message_id_without_ingress(
        self, tmp_path: Path, jetstream: OpenJetStream
    ) -> None:
        async with open_tasks(tmp_path) as owner, jetstream() as bus:
            request = opening()
            link = publishing_link(owner, bus)
            result = await owner.reserve(request, SOURCE, lambda: True)
            seen = await bus.subscribe(result.envelope.target)
            with (
                refuse_journal_updates(tmp_path),
                pytest.raises(asyncio.CancelledError),
            ):
                await cancel_waiter(owner, link._publish_reserved(request, result, {}))
            assert (await seen.next(HUNG_TEST_GUARD)).payload == result.payload
            replay = await link.send(request)
            assert replay.receipt.message_id == result.envelope.id
            await bus.flush()
            with pytest.raises(Timeout):
                await seen.next(0)
            async with open_tasks(tmp_path) as reader:
                assert await reader.reserve(request, SOURCE, lambda: True) == replay

    @pytest.mark.parametrize("updates", [nullcontext, refuse_journal_updates])
    async def test_disconnect_after_storage_refusal_keeps_the_refusal(
        self,
        tmp_path: Path,
        jetstream: OpenJetStream,
        updates: Callable[[Path], AbstractContextManager[object]],
    ) -> None:
        async with open_tasks(tmp_path) as owner, jetstream() as bus:
            await add_stream(
                bus,
                MESH_STREAM,
                [WORKER.subject],
                max_msgs=1,
                discard=Discard.NEW,
                timeout=HUNG_TEST_GUARD,
            )
            await publish(bus, WORKER.subject, b"full", timeout=HUNG_TEST_GUARD)
            request = opening()
            link = publishing_link(owner, bus, durable=True)
            result = await owner.reserve(request, SOURCE, lambda: True)
            with updates(tmp_path), pytest.raises(asyncio.CancelledError):
                await cancel_waiter(owner, link._publish_reserved(request, result, {}))
            replay = await link.send(request)
            assert isinstance(replay, StorageRefused)
            assert replay.message_id == result.envelope.id
            async with open_tasks(tmp_path) as reader:
                assert await reader.reserve(request, SOURCE, lambda: True) == replay

    async def test_lost_reservation_acknowledgement_publishes_once(
        self, tmp_path: Path, jetstream: OpenJetStream
    ) -> None:
        async with open_tasks(tmp_path) as owner, jetstream() as bus:
            link = publishing_link(owner, bus)
            seen = await bus.subscribe(WORKER.subject)
            request = opening()
            with lost_ack(owner):
                sent = await link.send(request)
            assert await link.send(request) == sent
            await bus.flush()
            assert (await seen.next(HUNG_TEST_GUARD)).payload
            with pytest.raises(Timeout):
                await seen.next(0)

    async def test_broken_log_prevents_mesh_startup(self, tmp_path: Path) -> None:
        async with open_tasks(tmp_path) as owner:
            await owner.reserve(opening(), SOURCE, lambda: True)
        with disk(tmp_path) as db:
            db.execute("DELETE FROM task_entries")
        with pytest.raises(JournalUnavailable):
            async with open_mesh(pinned(jetstream=True, store_dir=tmp_path)):
                pytest.fail("mesh started from incomplete history")
