"""Persist provider requests before sending them to the gateway."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from enum import StrEnum
from pathlib import Path
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, PositiveInt

from agentmesh.credentials.grants import Grant, GrantDenied, SandboxIdentity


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


class MutationJournal:
    """Store mutation intents and their gateway receipts in a trusted SQLite file."""

    def __init__(self, path: Path) -> None:
        self._path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS owners ("
                "workspace TEXT NOT NULL, sandbox_id TEXT NOT NULL, grant_id TEXT NOT NULL, "
                "revoking INTEGER NOT NULL, PRIMARY KEY (workspace, sandbox_id))"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS mutations ("
                "request_id TEXT PRIMARY KEY, intent TEXT NOT NULL, receipt_id TEXT)"
            )

    def record(self, mutation: Mutation) -> None:
        """Commit the immutable intent before any network mutation."""
        with closing(sqlite3.connect(self._path)) as db, db:
            grant = mutation.grant
            key = _sandbox_key(grant.binding.sandbox)
            grant_id = str(grant.id)
            if mutation.action is Action.ATTACH:
                owner = db.execute(
                    "INSERT INTO owners VALUES (?, ?, ?, 0) "
                    "ON CONFLICT (workspace, sandbox_id) DO UPDATE SET grant_id = excluded.grant_id "
                    "WHERE owners.grant_id = excluded.grant_id AND owners.revoking = 0",
                    (*key, grant_id),
                )
            else:
                owner = db.execute(
                    "UPDATE owners SET revoking = 1 "
                    "WHERE workspace = ? AND sandbox_id = ? AND grant_id = ?",
                    (*key, grant_id),
                )
            if owner.rowcount != 1:
                raise GrantDenied("the grant does not own an eligible sandbox")
            db.execute(
                "INSERT INTO mutations (request_id, intent) VALUES (?, ?)",
                (str(mutation.request_id), mutation.model_dump_json()),
            )

    def load(self, request_id: UUID) -> tuple[Mutation, str | None]:
        """Recover the original request and its receipt, if acknowledged."""
        with closing(sqlite3.connect(self._path)) as db:
            row = db.execute(
                "SELECT intent, receipt_id FROM mutations WHERE request_id = ?",
                (str(request_id),),
            ).fetchone()
        if row is None:
            raise KeyError(request_id)
        return Mutation.model_validate_json(row[0]), row[1]

    def acknowledge(self, request_id: UUID, receipt_id: str) -> None:
        """Record the receipt for future observations."""
        with closing(sqlite3.connect(self._path)) as db, db:
            updated = db.execute(
                "UPDATE mutations SET receipt_id = ? WHERE request_id = ? "
                "AND (receipt_id IS NULL OR receipt_id = ?)",
                (receipt_id, str(request_id), receipt_id),
            )
            if updated.rowcount != 1:
                raise ValueError("gateway receipt does not match the journal")

    def require_attachable(self, grant: Grant) -> None:
        """Reject admission and attach replay after revocation starts."""
        with closing(sqlite3.connect(self._path)) as db:
            row = db.execute(
                "SELECT revoking FROM owners "
                "WHERE workspace = ? AND sandbox_id = ? AND grant_id = ?",
                (*_sandbox_key(grant.binding.sandbox), str(grant.id)),
            ).fetchone()
        if row != (0,):
            raise GrantDenied("the grant no longer owns an eligible sandbox")

    def requests(self) -> tuple[UUID, ...]:
        """List recorded intents for recovery when a call was interrupted."""
        with closing(sqlite3.connect(self._path)) as db:
            rows = db.execute(
                "SELECT request_id FROM mutations ORDER BY rowid"
            ).fetchall()
        return tuple(UUID(row[0]) for row in rows)


def _sandbox_key(sandbox: SandboxIdentity) -> tuple[str, str]:
    return sandbox.workspace, sandbox.id
