"""Define durable provider intents and the journal used by credential consumers."""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, PositiveInt

from agentmesh.credentials.grants import CredentialError, Grant


class ReconciliationRequired(CredentialError):
    """Keep the sandbox quarantined until its authority is reconciled."""


class VersionConflict(CredentialError):
    """Require the supervisor to revalidate ownership before a fresh mutation."""


class Readiness(StrEnum):
    """Report whether the exact mutation has taken effect in the sandbox."""

    PENDING = "pending"
    READY = "ready"
    REVOKED = "revoked"
    FAILED = "failed"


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


class Journal(Protocol):
    """Persist credential decisions and receipts across supervisor restarts."""

    def record(self, mutation: Mutation) -> None:
        """Commit the grant decision and immutable intent in one transaction."""

    def load(self, request_id: UUID) -> tuple[Mutation, str | None]:
        """Recover the original request and its receipt, if acknowledged."""

    def acknowledge(self, request_id: UUID, receipt_id: str) -> None:
        """Save the receipt if it agrees with any previously recorded receipt."""

    def begin_revocation(self, grant: Grant) -> None:
        """Persist local revocation before contacting the gateway."""

    def require_attachable(self, grant: Grant) -> None:
        """Check whether the owning grant is still eligible to attach."""

    def requests(self, *, sandbox_id: str | None = None) -> frozenset[UUID]:
        """Discover recorded intents, optionally scoped to one sandbox."""
