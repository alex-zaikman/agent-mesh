"""Report which task budget a send or delivery consumed."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from agentmesh.contract.conversation import Status
from agentmesh.contract.protocol import Reason, Received, Send
from agentmesh.sidecar.state import Duplicate, Task


@dataclass(frozen=True, slots=True)
class BudgetUsage:
    clock: Callable[[], float]

    def refusal(
        self, task: Task, request: Send, code: Reason
    ) -> tuple[float | None, float | None]:
        branch = task.branches[request.conversation_id]
        match code:
            case Reason.EXHAUSTED if isinstance(request.action, str):
                return branch.exhausted_usage(request.action)
            case Reason.TURNS:
                return task.turn_usage
            case Reason.HOPS:
                return task.hop_usage(branch)
            case Reason.EXPIRED:
                return self.elapsed(task.timing)
            case _:
                return None, None

    def elapsed(self, timing: tuple[float, float]) -> tuple[float, float]:
        created, timeout = timing
        return self.clock() - created, timeout

    def admission(
        self, task: Task, decision: Received | Reason | Duplicate
    ) -> tuple[Reason | None, float, float]:
        if decision == Reason.EXPIRED:
            return Reason.EXPIRED, *self.elapsed(task.timing)
        # A child result closes its branch but can spend the last shared turn.
        if (
            isinstance(decision, Received)
            and task.turns_exhausted
            and not any(
                delivery.branch == decision.conversation_id and delivery.hops == 0
                for delivery in task.deliveries.values()
            )
        ):
            return Reason.TURNS, *task.turn_usage
        if isinstance(decision, Received) and decision.status == Status.EXHAUSTED:
            branch = task.branches[decision.conversation_id]
            if not task.allows_depth(branch.hops + 1):
                return Reason.HOPS, *task.hop_usage(branch)
            if not task.turns_exhausted:
                return Reason.EXHAUSTED, *branch.exhausted_usage()
            decision = Reason.TURNS
        reason = Reason.TURNS if decision == Reason.TURNS else None
        return reason, *task.turn_usage
