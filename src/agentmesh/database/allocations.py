"""Keep allocation evidence and name reservations in one exclusive local store."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path

from sqlalchemy import URL, Boolean, Column, Engine, MetaData, Table, Text, select

from agentmesh.database.connection import open_engine
from agentmesh.database.tasks import finish
from agentmesh.runtimes.sandbox import Allocation, Scope, UnresolvedAllocation

metadata = MetaData()
allocations = Table(
    "allocations",
    metadata,
    Column("name", Text, primary_key=True),
    Column("scope", Text, nullable=False),
    Column("snapshot", Text, nullable=False),
    Column("closed", Boolean, nullable=False),
)


class AllocationStore:
    def __init__(self, engine: Engine, scope: Scope) -> None:
        self.engine = engine
        self.scope = scope

    async def pending(self) -> list[Allocation]:
        def read() -> list[Allocation]:
            with self.engine.connect() as db:
                if db.scalar(
                    select(allocations.c.name)
                    .where(allocations.c.scope != self.scope.model_dump_json())
                    .limit(1)
                ):
                    raise UnresolvedAllocation("allocation scope changed")
                rows = db.execute(
                    select(allocations.c.name, allocations.c.snapshot).where(
                        ~allocations.c.closed
                    )
                )
                pending = []
                for name, snapshot in rows:
                    row = Allocation.model_validate_json(snapshot)
                    if row.scope != self.scope or row.name != name or row.result:
                        raise UnresolvedAllocation("allocation identity changed")
                    pending.append(row)
                return pending

        return await finish(read)

    async def reserve(self, allocation: Allocation) -> None:
        def insert() -> None:
            if allocation.scope != self.scope:
                raise UnresolvedAllocation(allocation.name)
            with self.engine.begin() as db:
                db.execute(
                    allocations.insert().values(
                        name=allocation.name,
                        scope=self.scope.model_dump_json(),
                        snapshot=allocation.model_dump_json(),
                        closed=False,
                    )
                )

        await finish(insert)

    async def replace(self, previous: Allocation, updated: Allocation) -> None:
        def write() -> None:
            if (
                previous.scope != self.scope
                or updated.scope != self.scope
                or previous.name != updated.name
            ):
                raise UnresolvedAllocation(previous.name)
            with self.engine.begin() as db:
                result = db.execute(
                    allocations.update()
                    .where(
                        allocations.c.name == previous.name,
                        allocations.c.snapshot == previous.model_dump_json(),
                        ~allocations.c.closed,
                    )
                    .values(
                        snapshot=updated.model_dump_json(),
                        closed=updated.result is not None,
                    )
                )
                if result.rowcount != 1:
                    raise UnresolvedAllocation(previous.name)

        await finish(write)


@contextmanager
def open_allocations(directory: Path, scope: Scope) -> Generator[AllocationStore]:
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (directory / "allocations.lock").open("a") as lock:
        try:
            flock(lock, LOCK_EX | LOCK_NB)
        except BlockingIOError:
            raise UnresolvedAllocation("allocation store already owned") from None
        with open_engine(
            URL.create("sqlite", database=str(directory / "allocations.sqlite"))
        ) as engine:
            metadata.create_all(engine)
            yield AllocationStore(engine, scope)
