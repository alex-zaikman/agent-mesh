"""Build independent claims for one sandbox and synchronize database writers."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import UUID

from sqlalchemy import URL

from agentmesh.credentials.grants import GrantDenied
from agentmesh.credentials.journal import Journal, Mutation
from agentmesh.database.journal import open_journal


def _attempt_claim(journal: Journal, claim: Mutation, start: Barrier) -> UUID | None:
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
        open_journal(database_url) as first,
        open_journal(database_url) as second,
        ThreadPoolExecutor(max_workers=2) as workers,
    ):
        start = Barrier(2, timeout=5)
        tasks = (
            workers.submit(_attempt_claim, first, first_claim, start),
            workers.submit(_attempt_claim, second, second_claim, start),
        )
        accepted = {winner for task in tasks if (winner := task.result()) is not None}
        return accepted, first.requests()
