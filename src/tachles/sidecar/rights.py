"""Bind a single use to a logical delivery across retries and launch changes."""

from __future__ import annotations

from hashlib import sha256
from typing import Literal
from uuid import UUID

from tachles.contract.approval import Proposal
from tachles.contract.remote import Assignment
from tachles.contract.subjects import AgentName
from tachles.sidecar.entries import Record
from tachles.sidecar.state import RightKey, Task


class Consumed(Record):
    member: AgentName
    assignment: Assignment
    operation: UUID | None = None
    intent: str | None = None

    @classmethod
    def approval(
        cls, member: str, assignment: Assignment, proposal: Proposal, owner: str
    ) -> Consumed:
        if (
            proposal.conversation_id,
            proposal.in_reply_to,
            proposal.delivery_attempt,
        ) != (assignment.branch, assignment.message, assignment.attempt):
            raise ValueError("wrong approval parent")
        identity = proposal.model_dump_json(exclude={"delivery_attempt"})
        digest = sha256(f"{len(owner)}:{owner}{identity}".encode()).hexdigest()
        return cls(
            member=member,
            assignment=assignment,
            operation=proposal.operation_id,
            intent=digest,
        )

    @property
    def key(self) -> RightKey:
        return self.assignment.branch, self.assignment.message, self.operation

    def assigned(self, task: Task) -> bool:
        a = self.assignment
        delivery = task.delivered(a.branch, self.member, a.message)
        return (
            a.task == task.id
            and delivery is not None
            and delivery.attempt == a.attempt
            and not task.sealed
            and task.bindings.get(self.member) == a.proxy
        )

    def current(self, task: Task, *, consent: bool = False) -> bool:
        if not self.assigned(task):
            return False
        branch = task.branches[self.assignment.branch]
        if branch.pending or not task.holding(
            self.assignment.branch, self.member, self.assignment.message
        ):
            return False
        live_branch = branch.rules.one_way or not branch.ended
        if self.operation is not None:
            return task.approval_permits(self.assignment.branch) and live_branch
        if consent:
            return task.approval_permits(self.assignment.branch)
        return live_branch

    def apply(self, task: Task) -> None:
        if (
            not self.current(task)
            or self.key in task.consumed
            or (self.operation is None) != (self.intent is None)
        ):
            raise ValueError("invalid or consumed right")
        task.consumed.add(self.key)


class Issued(Record):
    """Record that a consumed grant was returned to the live assignment."""

    issued: Literal[True] = True
    member: AgentName
    assignment: Assignment
    operation: UUID | None = None

    @property
    def key(self) -> RightKey:
        return self.assignment.branch, self.assignment.message, self.operation

    def apply(self, task: Task) -> None:
        right = Consumed(
            member=self.member, assignment=self.assignment, operation=self.operation
        )
        if (
            self.key not in task.consumed
            or self.key in task.issued
            or not right.current(task)
        ):
            raise ValueError("invalid or issued grant")
        task.issued.add(self.key)
