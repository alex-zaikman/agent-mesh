"""Publish only active routes visible to the caller."""

import pytest

from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.team import project
from tests.toolkit.team import roster, topic


def test_topic_visibility_does_not_expose_listener_inboxes() -> None:
    caller = SpawnContract("sender", ["jobs.*", "news.>", "peer"])
    peer = SpawnContract("peer", listen_to=["news.>"])
    worker = SpawnContract(
        "worker", listen_to=["jobs.*", "private.*"], queue_group="pool"
    )
    topics = [topic(name) for name in ("jobs.review", "news.release", "private.work")]
    view = project(caller, roster(caller, peer, worker), topics)
    assert [p.name for p in view.participants] == ["peer"]
    assert {route.subject: route.kind for route in view.destinations} == {
        peer.subject: "direct",
        "jobs.review": "pool",
        "news.release": "broadcast",
    }
    remaining = project(caller, roster(caller, worker), topics)
    assert [route.subject for route in remaining.destinations] == ["jobs.review"]


@pytest.mark.parametrize("other_group", [None, "other"])
def test_ambiguous_topic_rejected(other_group: str | None) -> None:
    caller = SpawnContract("sender", ["jobs.review"])
    first = SpawnContract("first", listen_to=["jobs.*"], queue_group="pool")
    second = SpawnContract("second", listen_to=["jobs.review"], queue_group=other_group)
    with pytest.raises(ValueError, match="ambiguous topic"):
        project(caller, roster(caller, first, second), [topic("jobs.review")])
