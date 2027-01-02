"""Keep task authority and the history needed to decide the next step."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
from uuid import UUID

from pydantic import BaseModel, Field, PrivateAttr

from tachles.contract.conversation import (
    Action,
    Budget,
    Conversation,
    Kind,
    MessageKind,
    Role,
    Status,
    Terminal,
)
from tachles.contract.envelope import Envelope
from tachles.contract.errors import SendRefused
from tachles.contract.protocol import Reason, Received, Send, SendReceipt
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import AgentName, agent_subject
from tachles.contract.team import Action as ManagementAction
from tachles.contract.team import ManagementResult
from tachles.contract.trace import TraceId
from tachles.logs.context import trace_or_new
from tachles.telemetry.context import Parent

OPERATION_SEPARATOR = ":"


class Duplicate(StrEnum):
    COPY = "duplicate"
    STALE = "stale_attempt"


class Opening(BaseModel):
    credential_profile: str | None = None
    requester: str
    target: str
    conversation: Conversation
    budget: Budget
    delegates: dict[AgentName, Conversation]
    trace_id: TraceId = Field(default_factory=trace_or_new)
    operation_id: UUID
    payload: str


def operation_key(sender: str | UUID, operation: UUID) -> str:
    return f"{sender}{OPERATION_SEPARATOR}{operation}"


def operation_id(key: str) -> UUID:
    return UUID(key.partition(OPERATION_SEPARATOR)[2])


def envelope_digest(payload: bytes) -> str:
    return sha256(payload).hexdigest()


@dataclass(frozen=True)
class Reserved:
    envelope: Envelope
    payload: bytes


class Publication(BaseModel, frozen=True):
    """Keep digests instead of the message body."""

    credential_profile: str | None = None
    header_digest: str | None = None
    message_id: UUID
    sender: str
    subject: str
    digest: str
    intent: str
    kind: MessageKind
    hops: int = Field(strict=True)
    parent: UUID | None
    branch: UUID | None
    source: UUID | None
    previous: MessageKind | None = None
    published: bool = False
    storage_refused: bool = False


class Branch(BaseModel):
    requester: str
    responder: str
    group: str | None
    subject: str
    rules: Conversation
    current: MessageKind
    latest: UUID
    hops: int
    counts: dict[MessageKind, int]
    parents: dict[Role, UUID] = Field(default_factory=dict)
    pending: UUID | None = None

    @property
    def next_hops(self) -> int:
        return self.hops + 1

    def proposal(self) -> Branch:
        return self.model_copy(
            update={"parents": self.parents.copy(), "counts": self.counts.copy()}
        )

    def role(self, name: str) -> Role | None:
        if name == self.responder:
            return Role.RESPONDER
        if name == self.requester:
            return Role.REQUESTER
        return None

    def target(self, role: Role) -> str:
        if role == Role.RESPONDER:
            return agent_subject(self.requester)
        return self.subject if self.group else agent_subject(self.responder)

    @property
    def ended(self) -> bool:
        return self.current in self.rules.end

    def exhausted_usage(self, attempted: MessageKind | None = None) -> tuple[int, int]:
        """Report the attempted cap or the first blocked choice in rule order."""
        choices = self.rules.rules[self.current].values()
        blocked = [kind for kinds in choices for kind in kinds]
        kind = attempted if attempted in blocked else blocked[0]
        return self.counts.get(kind, 0), self.rules.limits[kind]

    def authorize(self, sender: str, parent: UUID, kind: MessageKind) -> Reason | None:
        role = self.role(sender)
        if role is None:
            return Reason.UNKNOWN
        if self.pending:
            return Reason.CONFLICT
        decision = self.rules.evaluate(self.current, self.counts, role)
        if decision.status == Status.CLOSED:
            return Reason.CLOSED
        if decision.status == Status.EXHAUSTED:
            return Reason.EXHAUSTED
        if not decision.kinds:
            return Reason.WAITING
        if self.parents.get(role) != parent:
            return Reason.UNKNOWN
        if kind not in decision.kinds:
            return Reason.KIND
        return None

    def advance(self, step: Publication) -> None:
        # A pooled responder may be replaced while its publication is in flight.
        actor = Role.REQUESTER if step.sender == self.requester else Role.RESPONDER
        self.current = step.kind
        self.hops = step.hops
        self.latest = step.message_id
        self.counts[self.current] = self.counts.get(self.current, 0) + 1
        self.pending = None
        # Only consecutive moves may use the same received parent.
        for role in list(self.parents):
            if (
                role != actor
                or not self.rules.evaluate(self.current, self.counts, role).kinds
            ):
                del self.parents[role]


class LinkGeneration:
    """Identity token retired with the link, without retaining the link itself."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class DeliveryParent:
    generation: LinkGeneration
    parent: Parent


class Admission(BaseModel):
    _delivery_parent: DeliveryParent | None = PrivateAttr(default=None)
    branch: UUID
    consumer: str | None
    sequence: int | None
    attempt: int
    worker: str
    message_id: UUID
    hops: int

    def duplicate(self, item: Admission) -> Duplicate | None:
        if (
            not item.consumer
            or self.consumer != item.consumer
            or self.sequence != item.sequence
        ):
            return Duplicate.COPY
        if self.attempt >= item.attempt:
            return Duplicate.STALE
        return None


class Incoming(BaseModel):
    headers: dict[str, str] = Field(default_factory=dict)
    _waiting_for: UUID | None = PrivateAttr(default=None)
    _reply_required: bool = PrivateAttr(default=False)
    _admission: Admission | None = PrivateAttr(default=None)
    _opening: Parent | None = PrivateAttr(default=None)
    _header_digest: str | None = PrivateAttr(default=None)
    envelope: Envelope
    digest: str
    group: str | None = None
    consumer: str | None = None
    sequence: int | None = None
    attempt: int = 1


def delivery_key(
    message_id: UUID, recipient: str, group: str | None, subject: str
) -> str:
    return (
        f"{message_id}:group:{group}:{subject}"
        if group
        else f"{message_id}:agent:{recipient}"
    )


class MutationPhase(StrEnum):
    RESERVED = "reserved"
    RETIRED = "retired"
    FINISHED = "finished"


class MutationRecord(BaseModel, frozen=True):
    actor: UUID
    intent: str
    action: ManagementAction
    target: UUID | None
    charged: bool
    child: AgentName | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    phase: MutationPhase = MutationPhase.RESERVED
    outcome: ManagementResult | None = None


class Task(BaseModel):
    opening: Parent
    mutations: dict[str, MutationRecord] = Field(default_factory=dict)
    bindings: dict[str, UUID] = Field(default_factory=dict)
    sealed: bool = False
    outcome: Terminal | None = None
    result: UUID | None = None
    active_turns: set[str] = Field(default_factory=set)
    unanswered: dict[tuple[UUID, UUID], str] = Field(default_factory=dict)
    allow_returns: bool = False
    declared: bool = False
    consumed: set[tuple[UUID, UUID, UUID | None]] = Field(default_factory=set)
    id: UUID
    trace_id: TraceId
    created: float
    budget: Budget
    rules: Conversation
    delegates: dict[AgentName, Conversation]
    branches: dict[UUID, Branch] = Field(default_factory=dict)
    sends: dict[str, Publication] = Field(default_factory=dict)
    unsent: set[UUID] = Field(default_factory=set)
    deliveries: dict[str, Admission] = Field(default_factory=dict)
    refusals: dict[Reason, int] = Field(default_factory=dict)
    retries: int = 0
    wakes: int = 0
    # Messages whose recipient ended its turn without replying.
    _unanswered: set[UUID] = PrivateAttr(default_factory=set)

    @property
    def deadline(self) -> float:
        return self.created + self.budget.timeout

    def expired(self, now: float) -> bool:
        return now >= self.deadline

    def approval_open(self) -> bool:
        return (
            not self.sealed
            and not self.turns_exhausted
            and not any(
                branch.rules == self.rules and branch.ended
                for branch in self.branches.values()
            )
        )

    def approval_remaining(self, now: float) -> float:
        return max(0, self.deadline - now) if self.approval_open() else 0

    @property
    def turns_exhausted(self) -> bool:
        return len(self.deliveries) >= self.budget.turns

    @property
    def turn_usage(self) -> tuple[int, int]:
        return len(self.deliveries), self.budget.turns

    def hop_usage(self, branch: Branch) -> tuple[int, int]:
        return branch.hops, self.budget.hops

    @property
    def timing(self) -> tuple[float, float]:
        return self.created, self.budget.timeout

    def record_refusal(self, reason: Reason) -> None:
        self.refusals[reason] = self.refusals.get(reason, 0) + 1

    def allows_depth(self, depth: int) -> bool:
        return depth <= self.budget.hops

    def accepts_binding(self, name: str, target: UUID | None) -> bool:
        return not self.sealed and self.bindings.get(name, target) == target

    def declare(self, roster: Mapping[str, UUID]) -> None:
        self.declared = True
        self.bindings = dict(roster)

    def bind(self, name: str, launch: UUID) -> None:
        if not self.accepts_binding(name, launch):
            raise ValueError("stale route binding")
        self.bindings[name] = launch

    def proposal(self) -> Task:
        """Isolate reservation and admission changes from the rollback snapshot."""
        return self.model_copy(
            update={
                "delegates": self.delegates.copy(),
                "mutations": self.mutations.copy(),
                "bindings": self.bindings.copy(),
                "sends": self.sends.copy(),
                "unsent": self.unsent.copy(),
                "consumed": self.consumed.copy(),
                "active_turns": self.active_turns.copy(),
                "unanswered": self.unanswered.copy(),
                "deliveries": self.deliveries.copy(),
                "refusals": self.refusals.copy(),
                "branches": {
                    key: branch.proposal() for key, branch in self.branches.items()
                },
            }
        )

    def response(
        self, branch: UUID, message: UUID, recipient: str
    ) -> Publication | None:
        """A delegation has no destination branch and never answers its parent."""
        return next(
            (
                step
                for step in self.sends.values()
                if step.branch == branch
                and step.parent == message
                and step.sender == recipient
                and step.message_id not in self.unsent
            ),
            None,
        )

    def returning(
        self, branch_id: UUID, sender: str, parent: UUID | None, kind: MessageKind
    ) -> bool:
        branch = self.branches[branch_id]
        return (
            self.allow_returns
            and kind == Kind.RESULT
            and sender == branch.responder
            and parent is not None
            and branch.parents.get(Role.RESPONDER) == parent
            and not branch.pending
            and not self.sealed
            and not any(
                step.branch == branch_id
                and step.parent == parent
                and step.kind == Kind.RESULT
                and step.message_id not in self.unsent
                for step in self.sends.values()
            )
        )

    def snapshot(
        self, branch_id: UUID, contract: SpawnContract, parent: UUID | None
    ) -> tuple[Status, tuple[Action, ...]]:
        branch = self.branches[branch_id]
        role = branch.role(contract.name)
        if role is None:
            return Status.WAITING, ()
        decision = branch.rules.evaluate(branch.current, branch.counts, role)
        if decision.status == Status.CLOSED:
            return Status.CLOSED, ()
        kinds = decision.kinds
        if self.turns_exhausted:
            kinds = tuple(
                k for k in kinds if self.returning(branch_id, contract.name, parent, k)
            )
            if not kinds:
                return Status.EXHAUSTED, ()
        if not self.allows_depth(branch.next_hops):
            return Status.EXHAUSTED, ()
        if not decision.kinds:
            return decision.status, ()
        if branch.parents.get(role) != parent or branch.pending is not None:
            return Status.WAITING, ()
        try:
            target = contract.send_subject(branch.target(role))
        except SendRefused:
            return Status.WAITING, ()
        return Status.READY, tuple(Action(kind=k, target=target) for k in kinds)

    def parent(self, request: Send, sender: str) -> Admission | None:
        return self.delivered(request.conversation_id, sender, request.in_reply_to)

    def authorize_delegation(
        self, source: UUID, sender: str, parent: UUID, subject: str, operation: UUID
    ) -> tuple[Conversation, int] | Reason:
        delivery = self.delivered(source, sender, parent)
        if delivery is None:
            return Reason.PERMISSION
        branch = self.branches[source]
        if self.allow_returns and (
            branch.ended or branch.pending or not self.holding(source, sender, parent)
        ):
            return Reason.CLOSED
        grant = self.delegates.get(sender)
        if grant is None:
            return Reason.GRANT
        if any(
            step.source == source
            and step.parent == parent
            and step.subject == subject
            and step.branch is None
            and not (
                key == operation_key(sender, operation)
                and step.message_id in self.unsent
            )
            for key, step in self.sends.items()
        ):
            return Reason.CONFLICT
        return grant, delivery.hops + 1

    def delivered(self, source: UUID, sender: str, message: UUID) -> Admission | None:
        # Past deliveries survive a queue group changing responders.
        branch = self.branches.get(source)
        if branch is None or branch.role(sender) is None:
            return None
        return next(
            (
                d
                for d in self.deliveries.values()
                if d.branch == source and d.worker == sender and d.message_id == message
            ),
            None,
        )

    def holding(self, source: UUID, sender: str, message: UUID) -> bool:
        """Tell whether `message` is still the latest delivery to `sender`."""
        latest = None
        for delivery in self.deliveries.values():
            if delivery.branch == source and delivery.worker == sender:
                latest = delivery
        return latest is not None and latest.message_id == message

    def confirm(self, key: str) -> None:
        step = self.sends[key]
        if not step.published:
            if step.branch:
                self.branches[step.branch].advance(step)
            self.sends[key] = step.model_copy(update={"published": True})

    def receipt(
        self, request: Opening | Send, contract: SpawnContract, now: float
    ) -> SendReceipt:
        step = self.sends[operation_key(contract.name, request.operation_id)]
        if step.branch:
            status, actions = self.snapshot(step.branch, contract, step.parent)
        else:
            status = (
                Status.CLOSED
                if step.kind in self.opening_rules(step).end
                else Status.WAITING
            )
            actions = ()
        if status != Status.CLOSED and self.expired(now):
            status, actions = Status.EXHAUSTED, ()
        return SendReceipt(
            message_id=step.message_id,
            trace_id=self.trace_id,
            operation_id=request.operation_id,
            task_id=self.id,
            conversation_id=step.branch,
            status=status,
            actions=actions,
        )

    def opening_rules(self, step: Publication) -> Conversation:
        return (
            self.delegates[step.sender]
            if step.parent and not step.branch
            else self.rules
        )

    def publication(self, item: Incoming) -> Publication | None:
        message = item.envelope
        step = self.sends.get(operation_key(message.sender, message.operation_id))
        if not step or item.digest != step.digest or step.subject != message.target:
            return None
        return step

    def accept(
        self, key: str, step: Publication, admission: Admission, group: str | None
    ) -> None:
        branch_id = admission.branch
        worker = admission.worker
        message_id = admission.message_id
        previous = self.deliveries.get(key)
        if previous or step.branch:
            branch = self.branches[branch_id]
        else:
            if branch_id in self.branches:
                raise ValueError("duplicate branch")
            branch = Branch(
                requester=step.sender,
                responder=worker,
                group=group,
                subject=step.subject,
                rules=self.opening_rules(step),
                current=step.kind,
                latest=message_id,
                hops=step.hops,
                counts={step.kind: 1},
            )
            self.branches[branch_id] = branch
        if previous:
            self.retries += 1
        if group and (
            branch.latest == message_id
            or branch.parents.get(Role.RESPONDER) == message_id
            or branch.ended
        ):
            branch.responder = worker
        self.deliveries[key] = admission
        role = branch.role(worker)
        if role and branch.latest == message_id:
            branch.parents[role] = message_id

    def received(
        self, item: Incoming, contract: SpawnContract, admission: Admission
    ) -> Received:
        item._admission = admission
        branch_id = admission.branch
        message = item.envelope
        worker = contract.name
        status, actions = self.snapshot(branch_id, contract, message.id)
        fields = message.model_dump()
        fields["conversation_id"] = branch_id
        return Received(
            **fields,
            delivery_attempt=item.attempt,
            actions=actions,
            status=status,
            grant=None
            if self.allow_returns and self.turns_exhausted
            else self.delegates.get(worker),
        )
