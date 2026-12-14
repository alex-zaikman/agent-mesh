"""Keep allocation evidence and name reservations in one exclusive local store."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path

from sqlalchemy import (
    URL,
    Boolean,
    CheckConstraint,
    Column,
    Engine,
    Enum,
    Integer,
    MetaData,
    Table,
    Text,
    Uuid,
    select,
)

from agentmesh.database.connection import open_engine
from agentmesh.database.tasks import finish
from agentmesh.logs.context import current_correlation_id
from agentmesh.runtimes.sandbox import (
    Allocation,
    AllocationMode,
    AllocationResult,
    Scope,
    UnresolvedAllocation,
)

metadata = MetaData()
store_scope = Table(
    "store_scope",
    metadata,
    Column("id", Integer, CheckConstraint("id = 1"), primary_key=True),
    Column("gateway", Text, nullable=False),
    Column("workspace", Text, nullable=False),
    Column("agent", Text, nullable=False),
)
allocations = Table(
    "allocations",
    metadata,
    Column("name", Text, primary_key=True),
    Column("attempt", Uuid, nullable=False, unique=True),
    Column("correlation_id", Uuid, index=True),
    Column(
        "mode",
        Enum(AllocationMode, create_constraint=True, values_callable=list),
        nullable=False,
    ),
    Column("sandbox_id", Text, index=True),
    Column("instance", Text),
    Column("epoch", Text),
    Column("attach_request", Uuid),
    Column("attach_epoch", Text),
    Column("detach_request", Uuid),
    Column("stop_request", Uuid),
    Column("stopped", Boolean, nullable=False),
    Column("released", Boolean, nullable=False),
    Column("delete_request", Uuid),
    Column(
        "result",
        Enum(AllocationResult, create_constraint=True, values_callable=list),
        index=True,
    ),
    Column("unresolved", Text),
    CheckConstraint("NOT released OR stopped"),
    CheckConstraint("delete_request IS NULL OR released"),
)


class AllocationStore:
    def __init__(self, engine: Engine, scope: Scope) -> None:
        self.engine = engine
        self.scope = scope

    async def pending(self) -> list[Allocation]:
        def read() -> list[Allocation]:
            with self.engine.connect() as db:
                rows = db.execute(
                    select(allocations).where(allocations.c.result.is_(None))
                )
                pending = []
                for row in rows.mappings():
                    fields = {
                        key: row[key]
                        for key in Allocation.model_fields
                        if key != "scope"
                    }
                    allocation = Allocation.model_validate(
                        {"scope": self.scope, **fields}
                    )
                    if allocation.name != row.name:
                        raise UnresolvedAllocation("allocation identity changed")
                    pending.append(allocation)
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
                        correlation_id=current_correlation_id(),
                        **allocation.model_dump(exclude={"scope"}),
                    )
                )

        await finish(insert)

    async def replace(self, previous: Allocation, updated: Allocation) -> None:
        def write() -> None:
            if (
                previous.scope != self.scope
                or updated.scope != self.scope
                or previous.attempt != updated.attempt
            ):
                raise UnresolvedAllocation(previous.name)
            with self.engine.begin() as db:
                result = db.execute(
                    allocations.update()
                    .where(
                        allocations.c.name == previous.name,
                        allocations.c.result.is_(None),
                    )
                    .filter_by(**previous.model_dump(exclude={"scope"}))
                    .values(**updated.model_dump(exclude={"scope"}))
                )
                if result.rowcount != 1:
                    raise UnresolvedAllocation(previous.name)

        await finish(write)


@contextmanager
def open_allocations(directory: Path, scope: Scope) -> Generator[AllocationStore]:
    """Keep the agent name reserved when prior compute cannot be accounted for."""
    with ExitStack() as stack:
        try:
            store = stack.enter_context(_locked_store(directory, scope))
        except UnresolvedAllocation:
            raise
        except Exception as error:
            raise UnresolvedAllocation("cannot open allocation store") from error
        yield store


@contextmanager
def _locked_store(directory: Path, scope: Scope) -> Generator[AllocationStore]:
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
            with engine.begin() as db:
                saved = (
                    db.execute(
                        select(
                            store_scope.c.gateway,
                            store_scope.c.workspace,
                            store_scope.c.agent,
                        )
                    )
                    .mappings()
                    .one_or_none()
                )
                if saved is None:
                    db.execute(store_scope.insert().values(id=1, **scope.model_dump()))
                elif saved != scope.model_dump():
                    raise UnresolvedAllocation("allocation scope changed")
            yield AllocationStore(engine, scope)
