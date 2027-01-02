"""Generated retained-history sequences follow one winning write per predecessor."""

from __future__ import annotations

from uuid import uuid7

from hypothesis import given, settings
from hypothesis import strategies as st

from tachles.broker.server import local_server
from tachles.bus.client import connect
from tachles.bus.history import TaskStream, provision
from tachles.contract.subjects import TaskSubjects
from tachles.sidecar.retained import History
from tests.toolkit.conversations import opening
from tests.toolkit.history import HISTORY_BYTES, first_claim
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned


class TestRetainedModel:
    @given(st.lists(st.sampled_from(["lookup", "submit", "compete"]), max_size=6))
    @settings(max_examples=12, deadline=None)
    async def test_generated_claims_keep_one_winner(self, steps: list[str]) -> None:
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        key = message.task_id
        won = False
        async with (
            local_server(pinned(jetstream=True)) as server,
            connect(server.url) as left,
            connect(server.url) as right,
        ):
            a = History(TaskStream(left, subjects, HUNG_TEST_GUARD))
            b = History(TaskStream(right, subjects, HUNG_TEST_GUARD))
            await provision(a.stream, HISTORY_BYTES)
            for step in steps:
                match step:
                    case "lookup":
                        view = await a.lookup(key)
                        if won:
                            assert view is not None
                            assert view.task == first.create(key)
                        else:
                            assert view is None
                    case "submit":
                        claimed = await a.submit(key, None, first)
                        assert claimed is not won
                        won = True
                    case "compete":
                        claimed = await b.submit(key, None, first)
                        assert claimed is not won
                        won = True
            view = await a.lookup(key)
            if won:
                assert view is not None
                assert view.task == first.create(key)
            else:
                assert view is None
