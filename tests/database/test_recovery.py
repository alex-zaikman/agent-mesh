"""Reject corrupt task summaries and report uncertain SQLite writes safely."""

from __future__ import annotations

import logging
import math
from pathlib import Path

import pytest

from tachles.contract.conversation import Budget
from tachles.contract.protocol import Reason
from tachles.database.tasks import JournalUnavailable
from tachles.sidecar.tasks import open_tasks
from tests.toolkit.clock import EpochClock
from tests.toolkit.conversations import SOURCE, opening, reserve
from tests.toolkit.journal import disk, lost_ack, reject_write


class TestRecovery:
    @pytest.mark.parametrize(
        ("damage", "values"),
        [
            ("UPDATE tasks SET created=?", (math.inf,)),
            ("UPDATE tasks SET wakes=?", ("broken",)),
            ("UPDATE tasks SET wakes=?", (1.5,)),
            ("INSERT INTO task_refusals SELECT id,?,? FROM tasks", (Reason.TURNS, 1.5)),
        ],
    )
    async def test_invalid_summary_aborts_startup(
        self, tmp_path: Path, damage: str, values: tuple[object, ...]
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            await reserve(owner, opening())
        with disk(tmp_path) as db:
            db.execute(damage, values)
        with pytest.raises(JournalUnavailable):
            async with open_tasks(tmp_path):
                pytest.fail("corrupt task summary accepted")

    async def test_invalid_expired_deadline_blocks_lookup(self, tmp_path: Path) -> None:
        clock = EpochClock(1)
        request = opening(Budget(timeout=1))
        async with open_tasks(tmp_path, clock=clock) as owner:
            await reserve(owner, request)
            clock.advance(1)
            await owner.prune()
            with disk(tmp_path) as db:
                db.execute("UPDATE tasks SET timeout=?", (math.inf,))
            with pytest.raises(JournalUnavailable):
                await owner.reserve(request, SOURCE, lambda: True)

    async def test_lost_ack_reports_recovered_commit(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            with lost_ack(owner):
                await reserve(owner, opening())
        assert caplog.messages == [
            "task journal write error=OperationalError readback=COMMITTED"
        ]

    async def test_readback_retries_do_not_repeat_write_warning(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            with lost_ack(owner, offline=True):
                with pytest.raises(JournalUnavailable):
                    await reserve(owner, opening())
                with pytest.raises(JournalUnavailable):
                    await owner.prune()
            await owner.prune()
        assert caplog.messages == [
            "task journal write error=OperationalError readback=UNKNOWN"
        ]

    async def test_failed_insert_omits_sql_parameters_and_exception_text(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with open_tasks(tmp_path) as owner:
            with (
                reject_write(tmp_path, "INSERT ON task_entries"),
                pytest.raises(JournalUnavailable),
            ):
                await reserve(owner, opening())
        (warning,) = caplog.records
        assert (warning.levelno, warning.getMessage(), warning.exc_info) == (
            logging.WARNING,
            "task journal write error=IntegrityError readback=ABSENT",
            None,
        )
