"""Keep observed broker outcomes when a disconnected caller is waiting to record them."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path

import pytest

from tachles.bus.errors import Timeout
from tachles.bus.streams import Discard, add_stream, publish
from tachles.contract.protocol import StorageRefused
from tachles.contract.subjects import MESH_STREAM
from tachles.database.tasks import JournalUnavailable
from tachles.sidecar.tasks import open_tasks
from tachles.spawner import open_mesh
from tests.toolkit.conversations import SOURCE, WORKER, opening, refuse_journal_updates
from tests.toolkit.journal import cancel_waiter, disk, lost_ack, publishing_link
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.streams import OpenJetStream


class TestPublicationRecovery:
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
