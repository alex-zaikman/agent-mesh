"""Apply task decisions identically to an isolated proposal and a replay."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from uuid import UUID

from pydantic import BaseModel

from tachles.contract.conversation import Budget, Conversation
from tachles.contract.protocol import Reason
from tachles.contract.subjects import AgentName, agent_subject
from tachles.contract.team import Action, ManagementResult, ManagementStatus
from tachles.database.tasks import Entry, Head, Kind
from tachles.sidecar.state import (
    OPERATION_SEPARATOR,
    Admission,
    Duplicate,
    Incoming,
    MutationPhase,
    MutationRecord,
    Publication,
    Task,
    delivery_key,
    operation_key,
)
from tachles.telemetry.context import Parent


class Record(BaseModel, frozen=True, extra="forbid"):
    """Only the data needed to apply a decision, never its message body."""


class Start(Record):
    opening: Parent
    rules: Conversation
    budget: Budget
    delegates: dict[AgentName, Conversation]

    def create(self, head: Head) -> Task:
        if self.budget.timeout != head.timeout:
            raise ValueError("opening deadline mismatch")
        return Task(
            id=head.id,
            trace_id=head.trace_id,
            created=head.created,
            opening=self.opening,
            budget=self.budget,
            rules=self.rules,
            delegates=self.delegates.copy(),
        )


class SendEntry(Record):
    operation: UUID
    step: Publication
    start: Start | None = None
    binding: tuple[str, UUID] | None = None

    @property
    def kind(self) -> Kind:
        return Kind.OPEN if self.start else Kind.SEND

    def apply(self, task: Task) -> None:
        step = self.step
        key = operation_key(step.sender, self.operation)
        if key in task.sends or step.published or step.storage_refused:
            raise ValueError("invalid send reservation")
        if self.start:
            if (
                task.id != self.operation
                or task.sends
                or step.source
                or step.parent
                or step.branch
                or step.hops != 0
                or step.kind != task.rules.start
            ):
                raise ValueError("invalid opening")
        elif not step.source or not step.parent:
            raise ValueError("missing source branch")
        elif step.branch:
            branch = task.branches[step.branch]
            if (
                step.branch != step.source
                or branch.authorize(step.sender, step.parent, step.kind)
                or step.hops != branch.next_hops
                or step.previous != branch.current
            ):
                raise ValueError("invalid pending branch")
            branch.pending = self.operation
        else:
            grant = task.authorize_delegation(
                step.source, step.sender, step.parent, step.subject
            )
            if isinstance(grant, Reason):
                raise ValueError("unauthorized delegation")
            rules, hops = grant
            if step.kind != rules.start or step.hops != hops:
                raise ValueError("invalid delegation")
        if self.binding:
            name, launch = self.binding
            if step.subject != agent_subject(name) or not task.accepts_binding(
                name, launch
            ):
                raise ValueError("stale route binding")
            task.bindings[name] = launch
        task.sends[key] = step


class Published(Record):
    key: str
    message: UUID
    refused: bool

    def apply(self, task: Task) -> None:
        step = task.sends[self.key]
        if step.message_id != self.message:
            raise ValueError("publication identity mismatch")
        if self.refused:
            task.sends[self.key] = step.model_copy(update={"storage_refused": True})
        else:
            task.confirm(self.key)


class Seal(Record):
    def apply(self, task: Task) -> None:
        task.sealed = True


class Retired(Record):
    key: str
    target: UUID

    def apply(self, task: Task) -> None:
        record = task.mutations[self.key]
        if record.target != self.target or record.outcome:
            raise ValueError("wrong retired launch")
        task.mutations[self.key] = record.model_copy(
            update={"phase": MutationPhase.RETIRED}
        )


type Fact = Published | Retired | Seal


class Admit(Record):
    source: str
    key: str
    delivery: Admission
    group: str | None

    @property
    def kind(self) -> Kind:
        return Kind.ADMIT

    @classmethod
    def decide(
        cls, task: Task, item: Incoming, step: Publication, worker: str, branch: UUID
    ) -> Admit:
        message = item.envelope
        key = delivery_key(message.id, worker, item.group, message.target)
        prior = task.deliveries.get(key)
        return cls(
            source=operation_key(message.sender, message.operation_id),
            key=key,
            group=item.group,
            delivery=Admission(
                branch=prior.branch if prior else step.branch or branch,
                consumer=item.consumer,
                sequence=item.sequence,
                attempt=item.attempt,
                worker=worker,
                message_id=message.id,
                hops=message.hops,
            ),
        )

    def refusal(self, task: Task, step: Publication) -> Reason | Duplicate | None:
        worker = self.delivery.worker
        previous = task.deliveries.get(self.key)
        if previous and (duplicate := previous.duplicate(self.delivery)):
            return duplicate
        branch = (
            task.branches[self.delivery.branch] if previous or step.branch else None
        )
        if branch and not previous:
            to_worker = step.sender == branch.requester
            group = branch.group if to_worker else None
            recipient = branch.responder if to_worker else branch.requester
            if self.group != group or (not group and worker != recipient):
                return Reason.PERMISSION
        requester = branch.requester if branch else step.sender
        rules = branch.rules if branch else task.opening_rules(step)
        if (
            worker == requester
            and (self.group or not step.branch)
            and not rules.one_way
        ):
            return Reason.SELF
        if not previous and task.turns_exhausted:
            return Reason.TURNS
        return None

    def apply(self, task: Task) -> None:
        step = task.sends[self.source]
        delivery = self.delivery
        prior = task.deliveries.get(self.key)
        if (
            not step.published
            or step.message_id != delivery.message_id
            or step.hops != delivery.hops
            or self.key
            != delivery_key(step.message_id, delivery.worker, self.group, step.subject)
        ):
            raise ValueError("delivery identity mismatch")
        if self.refusal(task, step):
            raise ValueError("invalid admission")
        if prior and delivery.branch != prior.branch:
            raise ValueError("invalid redelivery")
        if step.branch and delivery.branch != step.branch:
            raise ValueError("wrong delivery branch")
        task.accept(self.key, step, delivery, self.group)


class Reserve(Record):
    key: str
    record: MutationRecord

    @property
    def kind(self) -> Kind:
        return Kind.RESERVE

    def apply(self, task: Task) -> None:
        operation = UUID(self.key.partition(OPERATION_SEPARATOR)[2])
        if (
            self.key in task.mutations
            or self.record.phase != MutationPhase.RESERVED
            or self.record.outcome
            or self.key != operation_key(self.record.actor, operation)
        ):
            raise ValueError("invalid management reservation")
        task.mutations[self.key] = self.record


class Finish(Record):
    key: str
    outcome: ManagementResult
    inherit: str | None = None

    @property
    def kind(self) -> Kind:
        return Kind.FINISH

    def apply(self, task: Task) -> None:
        record = task.mutations[self.key]
        result = self.outcome
        if (
            record.outcome
            or result.operation_id is None
            or self.key != operation_key(record.actor, result.operation_id)
        ):
            raise ValueError("invalid management finish")
        if result.result == ManagementStatus.DENIED:
            if result.name or result.launch_id or self.inherit:
                raise ValueError("denied launch")
        elif result.result != ManagementStatus.OK:
            raise ValueError("unexpected management outcome")
        elif record.action == Action.STOP:
            if result.name or result.launch_id != record.target or self.inherit:
                raise ValueError("invalid stop result")
        else:
            if (
                not result.name
                or result.subject != agent_subject(result.name)
                or not result.launch_id
                or result.previous_launch_id != record.target
            ):
                raise ValueError("invalid launch result")
            if not task.accepts_binding(result.name, record.target):
                raise ValueError("stale management binding")
            task.bindings[result.name] = result.launch_id
            if self.inherit:
                task.delegates.setdefault(result.name, task.delegates[self.inherit])
        charged = record.charged and (
            record.phase == MutationPhase.RETIRED
            or result.result != ManagementStatus.DENIED
        )
        task.mutations[self.key] = record.model_copy(
            update={
                "phase": MutationPhase.FINISHED,
                "charged": charged,
                "outcome": result,
            }
        )


type Change = SendEntry | Admit | Reserve | Finish


class Batch(Record):
    facts: tuple[Fact, ...] = ()
    change: Change | None = None
    reverse: bool = False

    @property
    def kind(self) -> Kind:
        if self.reverse:
            if self.change:
                raise ValueError("reversal with change")
            return Kind.REVERSE
        if self.change:
            return self.change.kind
        if not self.facts:
            raise ValueError("empty batch")
        return (
            Kind.RETIRE
            if any(isinstance(f, Retired) for f in self.facts)
            else Kind.FACTS
        )


@dataclass(frozen=True)
class Restored:
    head: Head
    opening: UUID
    task: Task


def replay(head: Head, counts: dict[str, int], rows: Iterator[Entry]) -> Restored:
    """Delay a change by one entry so a reversal never has to undo it."""
    task = None
    opening = None
    pending: Change | None = None
    revision = 0
    for row in rows:
        revision += 1
        batch = Batch.model_validate_json(row.data)
        if row.version.revision != revision or batch.kind != row.kind:
            raise ValueError("invalid entry sequence")
        if task is None:
            if (
                not isinstance(batch.change, SendEntry)
                or not batch.change.start
                or batch.facts
            ):
                raise ValueError("missing opening")
            opening = row.version.write_id
            task = batch.change.start.create(head)
        elif batch.kind == Kind.OPEN:
            raise ValueError("duplicate opening")
        if batch.reverse:
            if pending is None or pending.kind == Kind.OPEN:
                raise ValueError("invalid reversal")
        elif pending:
            pending.apply(task)
        for fact in batch.facts:
            fact.apply(task)
        pending = batch.change
    if task is None or opening is None or revision != head.version.revision:
        raise ValueError("incomplete task history")
    if pending:
        pending.apply(task)
    task.wakes = head.wakes
    task.refusals = {Reason(k): v for k, v in counts.items()}
    return Restored(head, opening, task)
