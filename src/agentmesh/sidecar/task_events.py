"""Format trusted task decisions for structured logs."""

from __future__ import annotations

import logging
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import dataclass
from time import perf_counter
from uuid import UUID

from agentmesh.contract.conversation import Conversation, MessageKind
from agentmesh.contract.protocol import (
    Delegation,
    Reason,
    Received,
    Send,
)
from agentmesh.contract.spawn import SpawnContract
from agentmesh.logs.events import ExportEvent, ExportField
from agentmesh.sidecar.state import (
    Branch,
    Duplicate,
    Incoming,
    Opening,
    Task,
    operation_key,
)
from agentmesh.sidecar.tracing import task_scope
from agentmesh.telemetry import context as ot


def _decision_rule(
    task: Task | None, branch: Branch | None, sender: str, request: Opening | Send
) -> tuple[Conversation | None, MessageKind | None]:
    rules = branch.rules if branch else task.rules if task else None
    match request:
        case Send(action=Delegation()) if task:
            rules = task.delegates.get(sender)
        case Send(action=str() as kind):
            return rules, kind
    return rules, rules.start if rules else None


@dataclass(frozen=True, slots=True)
class TaskEvents:
    logger: logging.Logger
    clock: Callable[[], float]

    def summary(self, task: Task) -> None:
        with task_scope(task):
            self.logger.info(
                ExportEvent.TASK_SUMMARY.value,
                extra={
                    ExportField.TASK_ID.value: str(task.id),
                    "rule": task.rules.name,
                    "sends": sum(s.published for s in task.sends.values()),
                    "refusals": dict(task.refusals),
                    ExportField.TURNS.value: len(task.deliveries),
                    "remaining": task.budget.turns - len(task.deliveries),
                    ExportField.RETRIES.value: task.retries,
                    ExportField.WAKES.value: task.wakes,
                    "elapsed": self.clock() - task.created,
                },
            )

    def conversation(
        self,
        task: Task | None,
        branch: UUID | None,
        contract: SpawnContract,
        request: Opening | Send,
        outcome: str,
        started: float,
        *,
        used: float | None = None,
        limit: float | None = None,
    ) -> None:
        current = task.branches[branch] if task and branch else None
        step = (
            task.sends.get(operation_key(contract.name, request.operation_id))
            if task
            else None
        )
        rules, kind = _decision_rule(task, current, contract.name, request)
        previous = current.current if current else None
        if step and not isinstance(outcome, Reason):
            # Matching ingress can advance the branch before the publisher returns.
            previous = step.previous
        self.logger.info(
            ExportEvent.CONVERSATION_DECISION.value,
            extra={
                ExportField.TASK_ID.value: str(task.id) if task else None,
                "used": used,
                "limit": limit,
                "conversation_id": str(branch) if branch else None,
                ExportField.OPERATION_ID.value: str(request.operation_id),
                "envelope_id": str(step.message_id) if step else None,
                "rule": rules.name if rules else None,
                "previous": previous,
                "kind": kind,
                "outcome": outcome,
                "duration": perf_counter() - started,
            },
        )

    def delivery(
        self,
        task: Task | None,
        item: Incoming,
        decision: Received | Reason | Duplicate,
        started: float,
        *,
        wake: bool,
        reason: Reason | None,
        used: float | None,
        limit: float | None,
    ) -> None:
        if isinstance(decision, Received):
            outcome = "admitted" if wake else "wait"
            conversation = str(decision.conversation_id)
        else:
            outcome = decision
            conversation = None
        with (
            ot.resume(task.opening.restore(task.trace_id))
            if task and item._opening
            else nullcontext()
        ):
            self.logger.info(
                ExportEvent.DELIVERY_DECISION.value,
                extra={
                    ExportField.TASK_ID.value: str(item.envelope.task_id),
                    "envelope_id": str(item.envelope.id),
                    "reason": reason,
                    "kind": item.envelope.kind,
                    ExportField.ATTEMPT.value: item.attempt,
                    "conversation_id": conversation,
                    "outcome": outcome,
                    ExportField.TURNS.value: len(task.deliveries) if task else None,
                    "used": used,
                    "limit": limit,
                    "duration": perf_counter() - started,
                },
            )

    def wake(self, message: Received) -> None:
        self.logger.info(
            ExportEvent.RUNTIME_WAKE.value,
            extra={
                ExportField.TASK_ID.value: str(message.task_id),
                "conversation_id": str(message.conversation_id),
                "envelope_id": str(message.id),
                ExportField.ATTEMPT.value: message.delivery_attempt,
            },
        )
