"""Order trusted task endings and evidence of a successful silent turn."""

from __future__ import annotations

from uuid import UUID

from pydantic import FiniteFloat

from tachles.contract.conversation import Kind, Role, Terminal
from tachles.sidecar.entries import Admit, Record
from tachles.sidecar.notices import NO_REPLY, NoticeKind
from tachles.sidecar.state import Task


class Started(Record):
    """Only a proven interruption permits another reply-required wake."""

    admission: Admit

    def apply(self, task: Task) -> None:
        self.admission.apply(task)
        task.active_turns.add(self.admission.key)


class Interrupted(Record):
    key: str
    attempt: int

    def apply(self, task: Task) -> None:
        if task.deliveries[self.key].attempt != self.attempt:
            raise ValueError("stale interruption")
        task.active_turns.remove(self.key)


class Unanswered(Record):
    failed: bool = False
    branch: UUID
    message: UUID
    recipient: str
    attempt: int

    def applies(self, task: Task) -> bool:
        current = task.delivered(self.branch, self.recipient, self.message)
        if not current or current.attempt != self.attempt or task.sealed:
            return False
        branch = task.branches[self.branch]
        role = branch.role(self.recipient)
        return bool(
            role
            and branch.parents.get(role) == self.message
            and not task.response(self.branch, self.message, self.recipient)
            and not branch.pending
            and branch.rules.evaluate(branch.current, branch.counts, role).kinds
            and (self.branch, self.message) not in task.unanswered
        )

    def apply(self, task: Task) -> None:
        if not self.applies(task):
            raise ValueError("stale turn outcome")
        task.unanswered[self.branch, self.message] = (
            NoticeKind.TURN_FAILED if self.failed else NO_REPLY
        )
        task.branches[self.branch].parents.clear()


def root_branch(task: Task, branch: UUID | None) -> bool:
    return branch is not None and any(
        d.branch == branch and d.hops == 0 for d in task.deliveries.values()
    )


def pending_return(task: Task) -> bool:
    for step in task.sends.values():
        if (
            step.kind == Kind.RESULT
            and step.message_id not in task.unsent
            and (
                root_branch(task, step.branch)
                or not any(
                    delivery.message_id == step.message_id
                    for delivery in task.deliveries.values()
                )
            )
        ):
            return True
    for key, branch in task.branches.items():
        if (
            task.returning(
                key, branch.responder, branch.parents.get(Role.RESPONDER), Kind.RESULT
            )
            and task.allows_depth(branch.next_hops)
            and Kind.RESULT
            in branch.rules.evaluate(
                branch.current, branch.counts, Role.RESPONDER
            ).kinds
        ):
            return True
    return False


class Ended(Record):
    outcome: Terminal
    observed: FiniteFloat
    result: UUID | None = None

    def applies(self, task: Task) -> bool:
        if task.sealed:
            return False
        if self.outcome == Terminal.EXPIRED:
            return task.expired(self.observed)
        if task.expired(self.observed):
            return False
        if self.outcome == Terminal.COMPLETED:
            return any(
                step.kind == Kind.RESULT
                and step.message_id == self.result
                and step.branch
                and root_branch(task, step.branch)
                and any(
                    d.message_id == step.message_id
                    and d.worker == task.branches[step.branch].requester
                    for d in task.deliveries.values()
                )
                for step in task.sends.values()
            )
        if self.outcome == Terminal.EXHAUSTED:
            return task.turns_exhausted and not pending_return(task)
        return self.outcome == Terminal.CANCELLED

    def apply(self, task: Task) -> None:
        if not self.applies(task):
            raise ValueError("ineligible task ending")
        task.sealed = True
        task.outcome = self.outcome
        task.result = self.result
