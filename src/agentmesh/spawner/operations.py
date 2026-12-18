"""Identify mesh operations and guard lifecycle ownership."""

from __future__ import annotations

import logging
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import UUID, uuid7

from agentmesh.contract.trace import TRACE_ID_FIELD
from agentmesh.logs.context import current_trace_id
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names

logger = logging.getLogger(__name__)

agent_owned: ContextVar[bool] = ContextVar("agent_owned", default=False)


@dataclass(frozen=True)
class Operation:
    """Identify an operation before it acquires any resources."""

    id: UUID
    trace_id: UUID
    parent: ot.Parent

    @classmethod
    def start(cls) -> Operation:
        """Inherit the caller's trace or start a new one."""
        operation_id = uuid7()
        with ot.operation(names.GROUP, identity=current_trace_id()):
            return cls(operation_id, UUID(int=ot.current().trace_id), ot.saved())

    def annotate(self, error: BaseException) -> None:
        """Attach safe trace identifiers to a propagated error."""
        error.add_note(f"operation_id={self.id} trace_id={self.trace_id.hex}")

    def fields(self) -> dict[str, str]:
        return {
            "operation_id": str(self.id),
            TRACE_ID_FIELD: self.trace_id.hex,
        }

    def log(self, event: str, **identity: str) -> None:
        """Log an operation with IDs that also appear in outcomes."""
        logger.info(
            "%s",
            event,
            extra={**self.fields(), **identity},
        )
