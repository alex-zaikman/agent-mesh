"""Identify mesh operations and guard lifecycle ownership."""

from __future__ import annotations

import logging
from contextlib import AbstractContextManager
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import UUID, uuid7

from opentelemetry.trace import Span

from agentmesh.contract.trace import TRACE_ID_FIELD
from agentmesh.logs.events import ExportField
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
        with ot.operation(names.GROUP):
            return cls(operation_id, ot.trace_id(), ot.saved())

    def span(self, name: str) -> AbstractContextManager[Span]:
        """Resume this operation across a detached launch or retirement."""
        return ot.operation(name, parent=self.parent.restore(self.trace_id))

    def resume(self) -> AbstractContextManager[None]:
        """Restore this operation for logs emitted outside its span."""
        return ot.resume(self.parent.restore(self.trace_id))

    def annotate(self, error: BaseException) -> None:
        """Attach safe trace identifiers to a propagated error."""
        error.add_note(f"operation_id={self.id} trace_id={self.trace_id.hex}")

    def fields(self) -> dict[str, str]:
        return {
            ExportField.OPERATION_ID.value: str(self.id),
            TRACE_ID_FIELD: self.trace_id.hex,
        }

    def log(self, event: str, **identity: str) -> None:
        """Log an operation with IDs that also appear in outcomes."""
        with self.resume():
            logger.info("%s", event, extra={**self.fields(), **identity})
