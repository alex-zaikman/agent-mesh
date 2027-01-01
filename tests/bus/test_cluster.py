"""Qualification invariants on the pinned server. Timing is reported separately."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from tachles.broker.errors import ServerStartError
from tests.toolkit.cluster import (
    LOAD,
    Cluster,
    assert_released,
    cluster,
    hold_cluster,
    layout,
    running,
)
from tests.toolkit.decisions import bucket, election, hidden, minority, races
from tests.toolkit.latency import counts, distribution


@pytest.fixture
async def replicated_bucket() -> AsyncIterator[Cluster]:
    async with cluster() as group:
        await bucket(group)
        yield group
    assert group.cleaned()


async def test_two_writers_one_revision_and_three_reconnected_readers(
    replicated_bucket: Cluster,
) -> None:
    rows = []
    await races(replicated_bucket, rows, 1)
    (row,) = rows
    assert {w["outcome"] for w in row["writes"]} == {"confirmed", "rejected"}
    assert row["delayed"]["outcome"] == "rejected"
    for phase in ("immediate", "reconnected"):
        assert {(sample["node"], sample["route"]) for sample in row[phase]} == {
            (node, route)
            for node in replicated_bucket.live
            for route in ("leader", "direct")
        }


@pytest.mark.parametrize(
    ("later", "outcome"),
    [(0, "confirmed"), (1, "confirmed"), (LOAD.history, "unknown")],
)
async def test_lost_reply_can_only_be_resolved_by_retained_evidence(
    replicated_bucket: Cluster, later: int, outcome: str
) -> None:
    row = {}
    await hidden(replicated_bucket, later, row)
    assert row["writer"]["outcome"] == "unknown"
    assert row["outcome"] == outcome


async def test_acknowledged_revision_survives_leader_crash(
    replicated_bucket: Cluster,
) -> None:
    row = {}
    await election(replicated_bucket, row)
    assert row["leader"] != row["new_leader"]
    assert row["history"][1] == row["committed"]
    assert row["stale"]["outcome"] == "rejected"


async def test_minority_cannot_confirm_and_majority_resolves_one_successor(
    replicated_bucket: Cluster,
) -> None:
    row = {}
    await minority(replicated_bucket, row)
    assert row["isolated"]["outcome"] == "unknown"
    seed, winner = row["history"]
    assert seed[0] == row["isolated"]["base"] == row["contender"]["base"]
    assert winner[1] in {row["isolated"]["value"], row["contender"]["value"]}
    assert row["progress"][0] > winner[0]


async def test_partial_startup_reaps_the_first_node(
    tmp_path: Path, held_port: int
) -> None:
    group = layout(tmp_path)
    group.nodes[1].port = held_port
    with pytest.raises(ServerStartError):
        async with running(group):
            pytest.fail("node started on an occupied port")
    assert_released(group.nodes[0])


async def test_cancellation_releases_every_node() -> None:
    async with asyncio.TaskGroup() as tasks:
        ready = asyncio.get_running_loop().create_future()
        task = tasks.create_task(hold_cluster(ready))
        group = await ready
        task.cancel()
    assert group.cleaned()
    for node in group.nodes:
        assert_released(node)


def test_failed_probes_and_late_redelivery_stay_visible() -> None:
    assert counts(
        [{"error": "timeout", "late": []}, {"receipt_ns": 4, "late": [{"attempt": 2}]}]
    ) == {"attempts": 2, "errors": 1, "misses": 1, "late": 1, "duplicates": 1}


def test_latency_uses_nearest_rank_for_the_tails() -> None:
    assert distribution(list(range(100, 0, -1)), steady=True) == {
        "count": 100,
        "median": 50.5,
        "p95": 95,
        "p99": 99,
    }
