"""Durable single-use relay decisions and observed outcomes. No executable requests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from time import time
from uuid import UUID

from sqlalchemy import (
    URL,
    Boolean,
    Column,
    Float,
    Integer,
    MetaData,
    Table,
    Text,
    Uuid,
    select,
    tuple_,
)

from agentmesh.contract.approval import Verdict
from agentmesh.contract.remote import Assignment, Binding, Effect, Evidence, Outcome
from agentmesh.database.connection import open_engine
from agentmesh.database.tasks import finish

PAGE_SIZE = 128

metadata = MetaData()
records = Table(
    "relay_evidence",
    metadata,
    Column("scope", Text, primary_key=True),
    Column("session", Uuid, primary_key=True),
    Column("worker", Uuid, primary_key=True),
    Column("proxy", Uuid, primary_key=True),
    Column("task", Uuid, primary_key=True, index=True),
    Column("branch", Uuid, primary_key=True),
    Column("message", Uuid, primary_key=True),
    Column("attempt", Integer, primary_key=True),
    Column("operation", Uuid, primary_key=True),
    Column("expires", Float, nullable=False, index=True),
    Column("decision", Text, nullable=False),
    Column("native", Boolean, nullable=False),
    Column("digest", Text, nullable=False),
    Column("owner", Text),
    Column("workspace", Text),
    Column("thread", Text),
    Column("card", Text),
    Column("received", Boolean, nullable=False),
    Column("effect", Text),
    Column("reported", Text),
)


@dataclass(frozen=True)
class Address:
    owner: str
    workspace: str
    thread: str
    card: str


@dataclass(frozen=True)
class Record:
    outcome: Outcome
    address: Address
    decision: Verdict
    native: bool
    reported: str | None
    expires: float


def key(identity: Evidence) -> dict[str, UUID | int]:
    return dict(
        session=identity.session,
        worker=identity.worker,
        operation=identity.operation,
        **identity.assignment.model_dump(),
    )


class Ledger:
    def __init__(self, path: Path, host: str, peer: str, binding: Binding) -> None:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not path.is_absolute() or path.is_symlink() or path.stat().st_mode & 0o077:
            raise ValueError("private absolute relay state directory required")
        self.url = URL.create("sqlite", database=str(path / "relay.sqlite"))
        self.scope = sha256(
            f"{host}:{peer}:{binding.model_dump_json()}".encode()
        ).hexdigest()

    async def purge(self) -> None:
        def clean() -> None:
            with open_engine(self.url) as engine, engine.begin() as db:
                metadata.create_all(db)
                db.execute(records.delete().where(records.c.expires <= time()))

        await finish(clean)

    async def claim(
        self,
        identity: Evidence,
        expires: float,
        decision: Verdict,
        native: bool,
        digest: str,
        address: Address | None = None,
    ) -> None:
        def write() -> None:
            with open_engine(self.url) as engine, engine.begin() as db:
                db.execute(
                    records.insert().values(
                        scope=self.scope,
                        **key(identity),
                        expires=expires,
                        decision=decision,
                        native=native,
                        digest=digest,
                        owner=address.owner if address else None,
                        workspace=address.workspace if address else None,
                        thread=address.thread if address else None,
                        card=address.card if address else None,
                        received=False,
                    )
                )

        await finish(write)

    async def observe(self, outcome: Outcome) -> bool:
        def update() -> bool:
            statement = (
                records.update()
                .filter_by(scope=self.scope, **key(outcome.evidence))
                .where(records.c.expires > time())
            )
            if outcome.effect:
                statement = statement.where(records.c.native.is_(True))
                if outcome.effect == Effect.CREATED:
                    statement = statement.where(records.c.decision == Verdict.APPROVED)
            with open_engine(self.url) as engine, engine.begin() as db:
                changed = False
                if outcome.received:
                    changed = bool(db.execute(statement.values(received=True)).rowcount)
                if outcome.effect:
                    result = db.execute(
                        statement.where(
                            records.c.effect.is_(None)
                            | (records.c.effect == Effect.UNKNOWN)
                        ).values(effect=outcome.effect)
                    )
                    changed |= bool(result.rowcount)
                return changed

        return await finish(update)

    async def reported(self, identity: Evidence, status: str) -> None:
        def update() -> None:
            with open_engine(self.url) as engine, engine.begin() as db:
                db.execute(
                    records.update()
                    .filter_by(scope=self.scope, **key(identity))
                    .values(reported=status)
                )

        await finish(update)

    async def entries(self, task: UUID | None = None) -> AsyncIterator[Record]:
        after = None
        while page := await self.read(task=task, after=after):
            for record in page:
                yield record
            if len(page) < PAGE_SIZE:
                return
            after = page[-1].outcome.evidence

    async def read(
        self,
        identity: Evidence | None = None,
        task: UUID | None = None,
        *,
        after: Evidence | None = None,
    ) -> list[Record]:
        def query() -> list[Record]:
            statement = (
                select(records)
                .filter_by(scope=self.scope)
                .where(records.c.expires > time())
            )
            if identity:
                statement = statement.filter_by(**key(identity))
            if task:
                statement = statement.filter_by(task=task)
            columns = tuple(records.primary_key.columns)
            if after:
                values = {"scope": self.scope, **key(after)}
                statement = statement.where(
                    tuple_(*columns) > tuple(values[c.name] for c in columns)
                )
            with open_engine(self.url) as engine, engine.connect() as db:
                entries = []
                for row in db.execute(statement.order_by(*columns).limit(PAGE_SIZE)):
                    assignment = Assignment(
                        proxy=row.proxy,
                        task=row.task,
                        branch=row.branch,
                        message=row.message,
                        attempt=row.attempt,
                    )
                    evidence = Evidence(
                        session=row.session,
                        worker=row.worker,
                        assignment=assignment,
                        operation=row.operation,
                    )
                    outcome = Outcome(
                        evidence=evidence,
                        received=row.received,
                        effect=Effect(row.effect) if row.effect else None,
                    )
                    entries.append(
                        Record(
                            outcome,
                            Address(row.owner, row.workspace, row.thread, row.card),
                            Verdict(row.decision),
                            row.native,
                            row.reported,
                            row.expires,
                        )
                    )
                return entries

        return await finish(query)
