"""Identify mesh operations and guard lifecycle ownership."""

from __future__ import annotations

import logging
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import UUID, uuid7

from agentmesh.logs.context import current_correlation_id

logger = logging.getLogger(__name__)

agent_owned: ContextVar[bool] = ContextVar("agent_owned", default=False)


@dataclass(frozen=True)
class Operation:
    """Identify an operation before it acquires any resources."""

    id: UUID
    correlation_id: UUID

    @classmethod
    def start(cls) -> Operation:
        """Inherit the caller's trace or start a new one."""
        operation_id = uuid7()
        return cls(operation_id, current_correlation_id() or operation_id)

    def annotate(self, error: BaseException) -> None:
        """Attach safe trace identifiers to a propagated error."""
        error.add_note(f"operation_id={self.id} correlation_id={self.correlation_id}")

    def fields(self) -> dict[str, str]:
        return {
            "operation_id": str(self.id),
            "correlation_id": str(self.correlation_id),
        }

    def log(self, event: str, **identity: str) -> None:
        """Log an operation with IDs that also appear in outcomes."""
        logger.info(
            "%s",
            event,
            extra={**self.fields(), **identity},
        )
