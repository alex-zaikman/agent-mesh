"""Account for all active tasks when mesh shutdown fails."""

from __future__ import annotations

from collections import Counter
from contextlib import AsyncExitStack
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from agentmesh.database.tasks import JournalUnavailable
from agentmesh.logs.events import ExportEvent
from agentmesh.spawner import open_mesh
from agentmesh.telemetry import names
from tests.toolkit.conversations import refuse_journal_updates
from tests.toolkit.meshes import Participant, require_receipt
from tests.toolkit.servers import pinned

if TYPE_CHECKING:
    from tests.toolkit.telemetry import Capture

pytest_plugins = ["tests.toolkit.telemetry"]


async def test_failed_journal_flush_still_accounts_for_every_task(
    tmp_path: Path, recording: Capture
) -> None:
    sender, worker = Participant(), Participant()
    tasks = []
    async with AsyncExitStack() as stack:
        mesh = await stack.enter_async_context(
            open_mesh(pinned(jetstream=True, store_dir=tmp_path))
        )
        await sender.spawn(mesh, "sender", can_talk_to=["worker"])
        await worker.spawn(mesh, "worker", can_talk_to=["sender"])
        for payload in ("first", "second"):
            receipt = require_receipt(await sender.send("worker", payload))
            tasks.append((str(receipt.task_id), receipt.trace_id.int))
            assert await worker.next() == payload

        assert [p.value for p in recording.points(names.TASKS)] == [2]
        with refuse_journal_updates(tmp_path), pytest.raises(JournalUnavailable):
            await stack.aclose()

    assert [p.value for p in recording.points(names.TASKS)] == [0]
    summaries = (
        entry.log_record
        for entry in recording.logs.get_finished_logs()
        if entry.log_record.body == ExportEvent.TASK_SUMMARY
    )
    assert Counter(
        ((log.attributes or {}).get("task_id"), log.trace_id) for log in summaries
    ) == Counter(tasks)
