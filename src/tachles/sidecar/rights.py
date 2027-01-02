"""Bind a single use to a logical delivery across retries and launch changes."""

from __future__ import annotations

from hashlib import sha256
from uuid import UUID

from tachles.contract.approval import Proposal
from tachles.contract.remote import Assignment
from tachles.contract.subjects import AgentName
from tachles.sidecar.entries import Record
from tachles.sidecar.state import Task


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
    def key(self) -> tuple[UUID, UUID, UUID | None]:
        return self.assignment.branch, self.assignment.message, self.operation

    def current(self, task: Task) -> bool:
        a = self.assignment
        delivery = task.delivered(a.branch, self.member, a.message)
        if (
            a.task != task.id
            or not delivery
            or delivery.attempt != a.attempt
            or task.sealed
            or task.bindings.get(self.member) != a.proxy
        ):
            return False
        branch = task.branches[a.branch]
        return (
            branch.responder == self.member
            and branch.current not in branch.rules.end
            and not branch.pending
            and a.message in branch.parents.values()
            and (self.operation is None or not task.turns_exhausted)
        )

    def apply(self, task: Task) -> None:
        if (
            not self.current(task)
            or self.key in task.consumed
            or (self.operation is None) != (self.intent is None)
        ):
            raise ValueError("invalid or consumed right")
        task.consumed.add(self.key)
