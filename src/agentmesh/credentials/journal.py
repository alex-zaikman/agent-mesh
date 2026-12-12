"""Persist provider requests before sending them to the gateway."""

from __future__ import annotations

from enum import StrEnum
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, PositiveInt
from sqlalchemy import URL, Engine, create_engine, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column, sessionmaker

from agentmesh.credentials.grants import Grant, GrantDenied
from agentmesh.settings.credentials import CredentialDatabaseSettings


class Action(StrEnum):
    """Identify a provider attachment mutation."""

    ATTACH = "attach"
    DETACH = "detach"


class Mutation(BaseModel):
    """Preserve the exact request needed for idempotent reconciliation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    request_id: UUID
    action: Action
    grant: Grant
    resource_version: PositiveInt
    recorded_at: AwareDatetime


class JournalTable(DeclarativeBase):
    """Declare the tables owned by the mutation journal."""


class SandboxOwner(JournalTable):
    """Reserve one sandbox for one grant and track when revocation starts."""

    __tablename__ = "owners"

    workspace: Mapped[str] = mapped_column(primary_key=True)
    sandbox_id: Mapped[str] = mapped_column(primary_key=True)
    grant_id: Mapped[str]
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
                        grant_id=str(grant.id),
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
                cls.grant_id == str(grant.id),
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

    request_id: Mapped[str] = mapped_column(primary_key=True)
    intent: Mapped[str]
    receipt_id: Mapped[str | None]


class MutationJournal:
    """Store intents and receipts for one gateway in a trusted database."""

    def __init__(self, database: str | URL | Engine | None = None) -> None:
        if database is None:
            database = CredentialDatabaseSettings().database_url.get_secret_value()

        self._owned_engine: Engine | None = None
        if isinstance(database, Engine):
            engine = database
        else:
            engine = create_engine(database, pool_pre_ping=True, hide_parameters=True)
            self._owned_engine = engine

        self._session_factory: sessionmaker[Session] | None = sessionmaker(engine)
        try:
            JournalTable.metadata.create_all(engine)
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        """End this journal's lifetime and dispose of any pool it owns."""
        self._session_factory = None
        if self._owned_engine is not None:
            self._owned_engine.dispose()
            self._owned_engine = None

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
            db.add(
                MutationRecord(
                    request_id=str(mutation.request_id),
                    intent=mutation.model_dump_json(),
                )
            )

    def load(self, request_id: UUID) -> tuple[Mutation, str | None]:
        """Recover the original request and its receipt, if acknowledged."""
        with self._sessions() as db:
            record = db.get(MutationRecord, str(request_id))
            if record is None:
                raise KeyError(request_id)
            return Mutation.model_validate_json(record.intent), record.receipt_id

    def acknowledge(self, request_id: UUID, receipt_id: str) -> None:
        """Save the receipt if it agrees with any previously recorded receipt."""
        statement = (
            update(MutationRecord)
            .where(
                MutationRecord.request_id == str(request_id),
                MutationRecord.receipt_id.is_(None)
                | (MutationRecord.receipt_id == receipt_id),
            )
            .values(receipt_id=receipt_id)
        )
        with self._sessions.begin() as db:
            if db.connection().execute(statement).rowcount != 1:
                raise ValueError("gateway receipt does not match the journal")

    def require_attachable(self, grant: Grant) -> None:
        """Reject admission and attach replay after revocation starts."""
        sandbox = grant.binding.sandbox
        with self._sessions() as db:
            owner = db.get(SandboxOwner, (sandbox.workspace, sandbox.id))
            if owner is None or owner.grant_id != str(grant.id) or owner.revoking:
                raise GrantDenied("the grant no longer owns an eligible sandbox")

    def requests(self) -> frozenset[UUID]:
        """Discover recorded intents after a supervisor restart."""
        with self._sessions() as db:
            return frozenset(
                UUID(key) for key in db.scalars(select(MutationRecord.request_id))
            )
