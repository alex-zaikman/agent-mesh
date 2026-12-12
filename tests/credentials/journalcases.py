"""Build independent claims for one sandbox and synchronize database writers."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier
from uuid import UUID, uuid4

from sqlalchemy import URL

from agentmesh.credentials.grants import (
    Grant,
    GrantDenied,
    SandboxIdentity,
    TaskBinding,
)
from agentmesh.credentials.journal import Action, Mutation, MutationJournal
from tests.credentials.kit import DEADLINE, PROFILE, PROVIDER


def competing_grants() -> tuple[Grant, Grant]:
    sandbox = SandboxIdentity(workspace="workspace", name="dedicated", id="sandbox-id")
    binding = TaskBinding(task_id="task", agent_id="agent", sandbox=sandbox)
    return (
        Grant(binding=binding, profile=PROFILE, provider=PROVIDER, deadline=DEADLINE),
        Grant(binding=binding, profile=PROFILE, provider=PROVIDER, deadline=DEADLINE),
    )


def intent(action: Action, grant: Grant) -> Mutation:
    return Mutation(
        request_id=uuid4(),
        action=action,
        grant=grant,
        resource_version=1,
        recorded_at=DEADLINE,
    )


def _attempt_claim(
    journal: MutationJournal, claim: Mutation, start: Barrier
) -> UUID | None:
    start.wait()
    try:
        journal.record(claim)
    except GrantDenied:
        return None
    return claim.request_id


def race_claims(
    database_url: URL, first_claim: Mutation, second_claim: Mutation
) -> tuple[set[UUID], frozenset[UUID]]:
    """Submit claims from separate engines and read back their durable intents."""
    with (
        closing(MutationJournal(database_url)) as first,
        closing(MutationJournal(database_url)) as second,
        ThreadPoolExecutor(max_workers=2) as workers,
    ):
        start = Barrier(2, timeout=5)
        tasks = (
            workers.submit(_attempt_claim, first, first_claim, start),
            workers.submit(_attempt_claim, second, second_claim, start),
        )
        accepted = {winner for task in tasks if (winner := task.result()) is not None}
        return accepted, first.requests()
