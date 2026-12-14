"""Describe outcomes reported to the trusted sidecar caller."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from agentmesh.runtimes.daemon import DaemonError
from agentmesh.runtimes.sandbox import RelayFailure


class NoticeKind(StrEnum):
    """Outcomes reported to the trusted service caller."""

    BUDGET_EXHAUSTED = "budget_exhausted"
    UNCONFIRMED = "unconfirmed"
    STORAGE_FULL = "storage_full"
    EXHAUSTED = "exhausted"
    OVERFLOW = "overflow"
    TURN_FAILED = "turn_failed"
    TURN_INTERRUPTED = "turn_interrupted"
    SIDECAR_EXITED = "sidecar_exited"
    REPLACEMENT_READY = "replacement_ready"
    REPLACEMENT_CANCELLED = "replacement_cancelled"
    REPLACEMENT_FAILED = "replacement_failed"
    CONTEXT_LOST = "context_lost"


@dataclass(frozen=True)
class Notice:
    """Report an outcome without including payloads or launch arguments."""

    kind: NoticeKind
    envelope_id: UUID | None = None
    accepted: bool | None = None
    reason: str | None = None
    status: int | None = None
    consumer: str | None = None
    sequence: int | None = None
    attempt: int | None = None
    stream: str | None = None
    limit: float | None = None
    task_id: UUID | None = None
    operation_id: UUID | None = None
    used: float | None = None
    conversation_id: UUID | None = None

    @classmethod
    def from_failure(
        cls,
        kind: NoticeKind,
        error: BaseException,
        *,
        envelope_id: UUID | None = None,
        task_id: UUID | None = None,
        operation_id: UUID | None = None,
        accepted: bool | None = None,
    ) -> Notice:
        """Describe a failure without exposing arbitrary exception text."""
        closure = error.closure if isinstance(error, DaemonError) else None
        status = closure.status if closure is not None else None
        if isinstance(error, RelayFailure):
            status = error.status
        return cls(
            kind,
            envelope_id=envelope_id,
            task_id=task_id,
            operation_id=operation_id,
            accepted=accepted,
            reason=closure.reason if closure is not None else type(error).__name__,
            status=status,
        )
