"""Commit ordered task entries and bounded summaries on the local SQLite writer."""

from __future__ import annotations

import logging
import math
from collections.abc import AsyncGenerator, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import Enum, StrEnum, auto
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import UUID

from sqlalchemy import (
    URL,
    Boolean,
    CheckConstraint,
    Column,
    Connection,
    Engine,
    Float,
    ForeignKey,
    Integer,
    MetaData,
    Row,
    Table,
    Text,
    Uuid,
    inspect,
    select,
)
from sqlalchemy import Enum as SqlEnum
from sqlalchemy.dialects.sqlite import insert
from sqlalchemy.exc import SQLAlchemyError

from tachles.database.connection import open_engine
from tachles.proc.tasks import run_blocking

logger = logging.getLogger(__name__)

JOURNAL_DIRECTORY = "mesh-tasks"


class Kind(StrEnum):
    OPEN = "open"
    SEND = "send"
    ADMIT = "admit"
    RESERVE = "reserve"
    FINISH = "finished"
    RETIRE = "retired"
    FACTS = "facts"
    REVERSE = "reverse"


metadata = MetaData()
tasks = Table(
    "tasks",
    metadata,
    Column("id", Text, primary_key=True),
    Column("trace_id", Uuid, nullable=False, index=True),
    Column("created", Float, nullable=False),
    Column("timeout", Float, nullable=False),
    Column("expired", Boolean, nullable=False),
    Column("revision", Integer, nullable=False),
    Column("write_id", Uuid, nullable=False),
    Column("wakes", Integer, nullable=False),
    CheckConstraint("revision > 0 AND wakes >= 0 AND timeout > 0"),
)

entries = Table(
    "task_entries",
    metadata,
    Column(
        "task_id", Text, ForeignKey(tasks.c.id, ondelete="CASCADE"), primary_key=True
    ),
    Column("revision", Integer, primary_key=True),
    Column("write_id", Uuid, nullable=False),
    Column(
        "kind",
        SqlEnum(
            Kind,
            values_callable=lambda kinds: [k.value for k in kinds],
            create_constraint=True,
        ),
        nullable=False,
    ),
    Column("data", Text, nullable=False),
    CheckConstraint("revision > 0"),
)

refusals = Table(
    "task_refusals",
    metadata,
    Column(
        "task_id", Text, ForeignKey(tasks.c.id, ondelete="CASCADE"), primary_key=True
    ),
    Column("reason", Text, primary_key=True),
    Column("total", Integer, nullable=False),
    CheckConstraint("total > 0"),
)


class JournalUnavailable(RuntimeError):
    """A task transaction could not be confirmed."""


@dataclass(frozen=True, slots=True)
class Version:
    revision: int
    write_id: UUID


@dataclass(frozen=True, slots=True)
class Head:
    id: UUID
    trace_id: UUID
    created: float
    timeout: float
    version: Version
    expired: bool
    wakes: int


@dataclass(frozen=True, slots=True)
class Entry:
    version: Version
    kind: Kind
    data: str


@dataclass(frozen=True, slots=True)
class Write:
    """A missing prior opens a task. A missing successor withdraws it."""

    key: UUID
    prior: Version | None
    head: Head | None
    counts: dict[str, int]
    entry: Entry | None = None


class Result(Enum):
    COMMITTED = auto()
    CONFLICT = auto()
    ABSENT = auto()
    UNKNOWN = auto()
    INCONSISTENT = auto()


def _head(db: Connection, key: UUID) -> Head | None:
    row = db.execute(select(tasks).where(tasks.c.id == str(key))).one_or_none()
    return _decode(row) if row else None


def _counter(value: object, *, minimum: int) -> int:
    if type(value) is not int or value < minimum:
        raise JournalUnavailable("invalid task counter")
    return value


def _decode(row: Row[Any]) -> Head:
    if (
        not isinstance(row.created, (int, float))
        or not isinstance(row.timeout, (int, float))
        or row.timeout <= 0
        or not math.isfinite(row.created + row.timeout)
    ):
        raise JournalUnavailable("invalid task deadline")
    return Head(
        UUID(row.id),
        row.trace_id,
        row.created,
        row.timeout,
        Version(_counter(row.revision, minimum=1), row.write_id),
        row.expired,
        _counter(row.wakes, minimum=0),
    )


def _entries(db: Connection, key: UUID, revision: int = 1) -> Iterator[Entry]:
    query = (
        select(entries)
        .where(entries.c.task_id == str(key), entries.c.revision >= revision)
        .order_by(entries.c.revision)
    )
    for row in db.execute(query):
        yield Entry(Version(row.revision, row.write_id), row.kind, row.data)


def _counts(db: Connection, key: UUID) -> dict[str, int]:
    query = select(refusals.c.reason, refusals.c.total).where(
        refusals.c.task_id == str(key)
    )
    return {row.reason: _counter(row.total, minimum=1) for row in db.execute(query)}


def _guard(db: Connection, write: Write) -> bool:
    prior = write.prior
    head = write.head
    key = str(write.key)
    if prior is not None:
        match = (
            tasks.c.id == key,
            tasks.c.revision == prior.revision,
            tasks.c.write_id == prior.write_id,
            tasks.c.expired.is_(False),
        )
        update = tasks.update().where(*match)
        if head is None or (write.entry and write.entry.kind == Kind.REVERSE):
            # A summary has the same revision but no reversible tail of its own.
            tail = (
                select(entries.c.kind)
                .where(
                    entries.c.task_id == key,
                    entries.c.revision == prior.revision,
                    entries.c.write_id == prior.write_id,
                )
                .scalar_subquery()
            )
            if head is None:
                return (
                    db.execute(tasks.delete().where(*match, tail == Kind.OPEN)).rowcount
                    == 1
                )
            update = update.where(
                tail.in_((Kind.SEND, Kind.ADMIT, Kind.RESERVE, Kind.FINISH))
            )
        return (
            db.execute(
                update.values(
                    revision=head.version.revision,
                    write_id=head.version.write_id,
                    wakes=head.wakes,
                    expired=head.expired,
                )
            ).rowcount
            == 1
        )
    if head is None:
        raise ValueError("cannot withdraw an absent task")
    create = insert(tasks).values(
        id=key,
        trace_id=head.trace_id,
        created=head.created,
        timeout=head.timeout,
        revision=head.version.revision,
        write_id=head.version.write_id,
        wakes=head.wakes,
        expired=head.expired,
    )
    return (
        db.execute(create.on_conflict_do_nothing(index_elements=[tasks.c.id])).rowcount
        == 1
    )


class Journal:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def read[T](
        self,
        restore: Callable[[Head, dict[str, int], Iterator[Entry]], T],
        key: UUID | None = None,
    ) -> list[T]:
        with self._engine.connect() as db:
            if key is None:
                inspector = inspect(db)
                if inspector.has_table(tasks.name) and any(
                    c["name"] == "snapshot" for c in inspector.get_columns(tasks.name)
                ):
                    raise JournalUnavailable(
                        "legacy task journal: drain and archive it before starting with an empty journal"
                    )
                metadata.create_all(db)
                db.commit()
            query = select(tasks).where(tasks.c.expired.is_(False))
            if key is not None:
                query = query.where(tasks.c.id == str(key))
            restored = []
            try:
                for row in db.execute(query):
                    head = _decode(row)
                    restored.append(
                        restore(head, _counts(db, head.id), _entries(db, head.id))
                    )
            except (ValueError, LookupError, TypeError) as error:
                raise JournalUnavailable("invalid task log") from error
            return restored

    def expiry(self, key: UUID) -> tuple[float, float] | None:
        with self._engine.connect() as db:
            head = _head(db, key)
            return (head.created, head.timeout) if head and head.expired else None

    def write(self, write: Write) -> Result:
        try:
            with self._engine.begin() as db:
                if not _guard(db, write):
                    return Result.CONFLICT
                self._append(db, write)
        except SQLAlchemyError as error:
            # Read back only after the failed transaction has drained.
            result = self.resolve(write)
            logger.warning(
                "task journal write error=%s readback=%s",
                type(error).__name__,
                result.name,
            )
            return result
        return Result.COMMITTED

    def _append(self, db: Connection, write: Write) -> None:
        key = str(write.key)
        if write.head is None:
            return
        if write.head.expired:
            db.execute(entries.delete().where(entries.c.task_id == key))
            db.execute(refusals.delete().where(refusals.c.task_id == key))
            return
        if entry := write.entry:
            db.execute(
                entries.insert().values(
                    task_id=key,
                    revision=entry.version.revision,
                    write_id=entry.version.write_id,
                    kind=entry.kind,
                    data=entry.data,
                )
            )
        if write.counts:
            statement = insert(refusals)
            db.execute(
                statement.on_conflict_do_update(
                    index_elements=[refusals.c.task_id, refusals.c.reason],
                    set_={"total": statement.excluded.total},
                ),
                [
                    {"task_id": key, "reason": reason, "total": total}
                    for reason, total in write.counts.items()
                ],
            )

    def resolve(self, write: Write) -> Result:
        """Absence is conclusive only after draining this single local writer."""
        try:
            with self._engine.connect() as db:
                head = _head(db, write.key)
                if head is None:
                    if write.head is None:
                        return Result.COMMITTED
                    return Result.ABSENT if write.prior is None else Result.INCONSISTENT
                if head.version == write.prior and not head.expired:
                    return Result.ABSENT
                if head != write.head or _counts(db, write.key) != write.counts:
                    return Result.INCONSISTENT
                if head.expired and next(_entries(db, write.key), None) is not None:
                    return Result.INCONSISTENT
                if (
                    write.entry
                    and next(_entries(db, write.key, head.version.revision), None)
                    != write.entry
                ):
                    return Result.INCONSISTENT
                return Result.COMMITTED
        except SQLAlchemyError:
            return Result.UNKNOWN
        except JournalUnavailable, ValueError, LookupError, TypeError:
            return Result.INCONSISTENT


async def finish[T](operation: Callable[[], T]) -> T:
    """Drain a submitted transaction before releasing its owner's lock."""
    try:
        return await run_blocking(operation)
    except SQLAlchemyError as error:
        raise JournalUnavailable("task store unavailable") from error


@asynccontextmanager
async def open_journal(store: Path | None) -> AsyncGenerator[Journal]:
    with TemporaryDirectory() as scratch:
        directory = (store or Path(scratch)) / JOURNAL_DIRECTORY
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        url = URL.create("sqlite", database=str(directory / "journal.sqlite"))
        with open_engine(url) as engine:
            yield Journal(engine)
