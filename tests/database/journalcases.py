"""Build independent claims for one sandbox and synchronize database writers."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from uuid import UUID

from sqlalchemy import URL, Engine, Select, event
from sqlalchemy.engine import Connection, ExecutionContext

from agentmesh.credentials.grants import GrantDenied
from agentmesh.credentials.journal import Journal, Mutation
from agentmesh.database.connection import open_engine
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
        open_engine(database_url) as first_engine,
        open_engine(database_url) as second_engine,
        open_journal(first_engine) as first,
        open_journal(second_engine) as second,
        ThreadPoolExecutor(max_workers=2) as workers,
    ):
        start = Barrier(2, timeout=5)
        if database_url.get_backend_name() == "postgresql":
            reads = Barrier(2, timeout=5)
            _synchronize_first_select(first_engine, reads)
            _synchronize_first_select(second_engine, reads)
        tasks = (
            workers.submit(_attempt_claim, first, first_claim, start),
            workers.submit(_attempt_claim, second, second_claim, start),
        )
        accepted = {winner for task in tasks if (winner := task.result()) is not None}
        return accepted, first.requests()


def _synchronize_first_select(engine: Engine, reads: Barrier) -> None:
    """Hold both owner reads before either PostgreSQL transaction can insert."""
    selected = Event()

    def after_cursor_execute(
        _connection: Connection,
        _cursor: object,
        _statement: str,
        _parameters: object,
        context: ExecutionContext,
        _executemany: bool,
    ) -> None:
        if (
            not selected.is_set()
            and context.compiled is not None
            and isinstance(context.compiled.statement, Select)
        ):
            selected.set()
            reads.wait()

    event.listen(engine, "after_cursor_execute", after_cursor_execute)
