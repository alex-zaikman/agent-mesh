"""Persist the credential journal with SQLAlchemy."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import Engine, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from agentmesh.contract.sandbox import SandboxIdentity
from agentmesh.credentials.grants import Grant, GrantDenied, TaskBinding
from agentmesh.credentials.journal import Action, Journal, Mutation
from agentmesh.database.connection import (
    DatabaseTarget,
    open_engine,
    require_persistent,
)


class JournalTable(DeclarativeBase):
    """Declare the tables owned by the mutation journal."""


class SandboxOwner(JournalTable):
    """Reserve one sandbox for one grant and track when revocation starts."""

    __tablename__ = "owners"

    workspace: Mapped[str] = mapped_column(primary_key=True)
    sandbox_id: Mapped[str] = mapped_column(primary_key=True)
    grant_id: Mapped[UUID]
    revoking: Mapped[bool]

    @classmethod
    def claim(cls, db: Session, grant: Grant) -> None:
        """Reserve an unclaimed sandbox or extend the owning grant's reservation."""
        if cls._mark(db, grant, revoking=False):
            return
        sandbox = grant.binding.sandbox
        identity = (sandbox.workspace, sandbox.id)
        if db.get(cls, identity) is not None:
            raise GrantDenied("the grant does not own an eligible sandbox")

        # Another transaction can claim the sandbox between lookup and insert.
        try:
            with db.begin_nested():
                db.add(
                    cls(
                        workspace=sandbox.workspace,
                        sandbox_id=sandbox.id,
                        grant_id=grant.id,
                        revoking=False,
                    )
                )
        except IntegrityError as error:
            if cls._mark(db, grant, revoking=False):
                return
            if db.get(cls, identity) is None:
                raise
            raise GrantDenied("the grant does not own an eligible sandbox") from error

    @classmethod
    def begin_revocation(cls, db: Session, grant: Grant) -> None:
        """Mark the owning grant as revoking in the current transaction."""
        if not cls._mark(db, grant, revoking=True):
            raise GrantDenied("the grant does not own an eligible sandbox")

    @classmethod
    def _mark(cls, db: Session, grant: Grant, *, revoking: bool) -> bool:
        sandbox = grant.binding.sandbox
        statement = (
            update(cls)
            .where(
                cls.workspace == sandbox.workspace,
                cls.sandbox_id == sandbox.id,
                cls.grant_id == grant.id,
            )
            .values(revoking=revoking)
        )
        if not revoking:
            # Keep the ownership check and intent insertion serialized with revocation.
            statement = statement.where(cls.revoking.is_(False))
        return db.connection().execute(statement).rowcount == 1


class MutationRecord(JournalTable):
    """Store an immutable intent and its optional gateway receipt."""

    __tablename__ = "mutations"

    request_id: Mapped[UUID] = mapped_column(primary_key=True)
    action: Mapped[str]
    grant_id: Mapped[UUID]
    workspace: Mapped[str]
    sandbox_id: Mapped[str] = mapped_column(index=True)
    sandbox_name: Mapped[str]
    task_id: Mapped[str]
    agent_id: Mapped[str]
    profile: Mapped[str]
    provider: Mapped[str]
    deadline: Mapped[datetime]
    recorded_at: Mapped[datetime]
    # The gateway's uint64 can exceed the signed integer range of both databases.
    resource_version: Mapped[str]
    receipt_id: Mapped[str | None]

    @classmethod
    def from_mutation(cls, mutation: Mutation) -> MutationRecord:
        grant = mutation.grant
        binding = grant.binding
        sandbox = binding.sandbox
        return cls(
            request_id=mutation.request_id,
            action=mutation.action.value,
            grant_id=grant.id,
            workspace=sandbox.workspace,
            sandbox_id=sandbox.id,
            sandbox_name=sandbox.name,
            task_id=binding.task_id,
            agent_id=binding.agent_id,
            profile=grant.profile,
            provider=grant.provider,
            deadline=grant.deadline.astimezone(UTC).replace(tzinfo=None),
            recorded_at=mutation.recorded_at.astimezone(UTC).replace(tzinfo=None),
            resource_version=str(mutation.resource_version),
        )

    def mutation(self) -> Mutation:
        sandbox = SandboxIdentity(
            workspace=self.workspace, id=self.sandbox_id, name=self.sandbox_name
        )
        grant = Grant(
            id=self.grant_id,
            binding=TaskBinding(
                task_id=self.task_id, agent_id=self.agent_id, sandbox=sandbox
            ),
            profile=self.profile,
            provider=self.provider,
            deadline=self.deadline.replace(tzinfo=UTC),
        )
        return Mutation(
            request_id=self.request_id,
            action=Action(self.action),
            grant=grant,
            resource_version=int(self.resource_version),
            recorded_at=self.recorded_at.replace(tzinfo=UTC),
        )


class MutationJournal:
    """Store intents and receipts for one gateway in a trusted database."""

    def __init__(self, engine: Engine) -> None:
        require_persistent(engine.url)
        JournalTable.metadata.create_all(engine)
        self._session_factory: sessionmaker[Session] | None = sessionmaker(engine)

    def close(self) -> None:
        """End the journal's session scope."""
        self._session_factory = None

    @property
    def _sessions(self) -> sessionmaker[Session]:
        if self._session_factory is None:
            raise RuntimeError("the credential journal is closed")
        return self._session_factory

    def record(self, mutation: Mutation) -> None:
        """Commit the grant decision and immutable intent in one transaction."""
        with self._sessions.begin() as db:
            match mutation.action:
                case Action.ATTACH:
                    SandboxOwner.claim(db, mutation.grant)
                case Action.DETACH:
                    SandboxOwner.begin_revocation(db, mutation.grant)
            db.add(MutationRecord.from_mutation(mutation))

    def load(self, request_id: UUID) -> tuple[Mutation, str | None]:
        """Recover the original request and its receipt, if acknowledged."""
        with self._sessions() as db:
            record = db.get(MutationRecord, request_id)
            if record is None:
                raise KeyError(request_id)
            return record.mutation(), record.receipt_id

    def acknowledge(self, request_id: UUID, receipt_id: str) -> None:
        """Save the receipt if it agrees with any previously recorded receipt."""
        statement = (
            update(MutationRecord)
            .where(
                MutationRecord.request_id == request_id,
                MutationRecord.receipt_id.is_(None)
                | (MutationRecord.receipt_id == receipt_id),
            )
            .values(receipt_id=receipt_id)
        )
        with self._sessions.begin() as db:
            if db.connection().execute(statement).rowcount != 1:
                raise ValueError("gateway receipt does not match the journal")

    def begin_revocation(self, grant: Grant) -> None:
        """Persist local revocation before contacting the gateway."""
        with self._sessions.begin() as db:
            SandboxOwner.begin_revocation(db, grant)

    def require_attachable(self, grant: Grant) -> None:
        """Check whether the owning grant is still eligible to attach."""
        sandbox = grant.binding.sandbox
        with self._sessions() as db:
            owner = db.get(SandboxOwner, (sandbox.workspace, sandbox.id))
            if owner is None or owner.grant_id != grant.id or owner.revoking:
                raise GrantDenied("the grant no longer owns an eligible sandbox")

    def requests(self, *, sandbox_id: str | None = None) -> frozenset[UUID]:
        """Discover recorded intents, optionally scoped to one sandbox."""
        statement = select(MutationRecord.request_id)
        if sandbox_id is not None:
            statement = statement.where(MutationRecord.sandbox_id == sandbox_id)
        with self._sessions() as db:
            return frozenset(db.scalars(statement))


@contextmanager
def open_journal(database: DatabaseTarget | None = None) -> Generator[Journal]:
    """Open a journal for one supervisor lifetime."""
    with open_engine(database) as engine, closing(MutationJournal(engine)) as journal:
        yield journal
