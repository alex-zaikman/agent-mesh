"""Keep task authority and the history needed to decide the next step."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
from uuid import UUID, uuid7

from pydantic import BaseModel, Field, PrivateAttr

from agentmesh.contract.conversation import (
    MAX_KIND_LENGTH,
    Action,
    Budget,
    Conversation,
    CustomKind,
    MessageKind,
    Role,
    Status,
)
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES, Envelope, encode_envelope
from agentmesh.contract.errors import ProtocolError, SendRefused
from agentmesh.contract.protocol import Delegation, Reason, Received, Send, SendReceipt
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import AgentName, agent_subject
from agentmesh.contract.team import ManagementResult
from agentmesh.contract.trace import TraceId
from agentmesh.logs.context import trace_or_new
from agentmesh.telemetry.context import Parent

# Limit repeated destinations in action snapshots passed through the environment.
MAX_ROUTE_LENGTH = 1024
WAKE_CONTEXT_ALLOWANCE = 256
MAX_ACTION_OVERHEAD = (
    len(Action(kind=CustomKind("x" * MAX_KIND_LENGTH), target="").model_dump_json()) + 1
)  # Separator between actions.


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


def operation_key(sender: str, operation: UUID) -> str:
    return f"{sender}:{operation}"


def envelope_digest(payload: bytes) -> str:
    return sha256(payload).hexdigest()


@dataclass(frozen=True)
class Reserved:
    envelope: Envelope
    payload: bytes


class Publication(BaseModel):
    """Keep digests instead of the message body."""

    credential_profile: str | None = None
    header_digest: str | None = None
    message_id: UUID
    sender: str
    subject: str
    digest: str
    intent: str
    kind: MessageKind
    hops: int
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

    def exhausted_usage(self, attempted: MessageKind | None = None) -> tuple[int, int]:
        """Report the attempted cap or the first blocked choice in rule order."""
        choices = self.rules.rules[self.current].values()
        blocked = [kind for kinds in choices for kind in kinds]
        kind = attempted if attempted in blocked else blocked[0]
        return self.counts.get(kind, 0), self.rules.limits[kind]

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


class Incoming(BaseModel):
    headers: dict[str, str] = Field(default_factory=dict)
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


class MutationRecord(BaseModel, frozen=True):
    actor: UUID
    intent: str
    action: str
    target: UUID | None
    charged: bool
    phase: str = "reserved"
    outcome: ManagementResult | None = None


class Task(BaseModel):
    opening: Parent
    mutations: dict[str, MutationRecord] = Field(default_factory=dict)
    bindings: dict[str, UUID] = Field(default_factory=dict)
    sealed: bool = False
    id: UUID
    trace_id: TraceId
    created: float
    budget: Budget
    rules: Conversation
    delegates: dict[AgentName, Conversation]
    branches: dict[UUID, Branch] = Field(default_factory=dict)
    sends: dict[str, Publication] = Field(default_factory=dict)
    deliveries: dict[str, Admission] = Field(default_factory=dict)
    refusals: dict[Reason, int] = Field(default_factory=dict)
    retries: int = 0
    wakes: int = 0

    @property
    def deadline(self) -> float:
        return self.created + self.budget.timeout

    def expired(self, now: float) -> bool:
        return now >= self.deadline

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

    def proposal(self) -> Task:
        """Isolate reservation and admission changes from the rollback snapshot."""
        return self.model_copy(
            update={
                "delegates": self.delegates.copy(),
                "mutations": self.mutations.copy(),
                "bindings": self.bindings.copy(),
                "sends": self.sends.copy(),
                "deliveries": self.deliveries.copy(),
                "refusals": self.refusals.copy(),
                "branches": {
                    key: branch.proposal() for key, branch in self.branches.items()
                },
            }
        )

    def snapshot(
        self, branch: Branch, contract: SpawnContract, parent: UUID | None
    ) -> tuple[Status, tuple[Action, ...]]:
        role = branch.role(contract.name)
        if role is None:
            return Status.WAITING, ()
        decision = branch.rules.evaluate(branch.current, branch.counts, role)
        if decision.status == Status.CLOSED:
            return Status.CLOSED, ()
        if not self.allows_depth(branch.hops + 1) or self.turns_exhausted:
            return Status.EXHAUSTED, ()
        if not decision.kinds:
            return decision.status, ()
        if branch.parents.get(role) != parent or branch.pending is not None:
            return Status.WAITING, ()
        try:
            target = contract.send_subject(branch.target(role))
        except SendRefused:
            return Status.WAITING, ()
        return Status.READY, tuple(
            Action(kind=k, target=target) for k in decision.kinds
        )

    def parent(self, request: Send, sender: str) -> Admission | None:
        return next(
            (
                d
                for d in self.deliveries.values()
                if d.branch == request.conversation_id
                and d.worker == sender
                and d.message_id == request.in_reply_to
            ),
            None,
        )

    def authorize(self, request: Send, contract: SpawnContract) -> Reason | None:
        branch = self.branches[request.conversation_id]
        role = branch.role(contract.name)
        if role is None:
            return Reason.UNKNOWN
        if branch.pending:
            return Reason.CONFLICT
        decision = branch.rules.evaluate(branch.current, branch.counts, role)
        if decision.status == Status.CLOSED:
            return Reason.CLOSED
        if decision.status == Status.EXHAUSTED:
            return Reason.EXHAUSTED
        if not decision.kinds:
            return Reason.WAITING
        if branch.parents.get(role) != request.in_reply_to:
            return Reason.UNKNOWN
        if request.action not in decision.kinds:
            return Reason.KIND
        return None

    def reserve(
        self,
        request: Opening | Send,
        contract: SpawnContract,
        subject: str,
        intent: str,
        max_payload: int,
    ) -> Reserved | Reason:
        parent = branch_id = source = None
        destination = contract.subject
        rules = self.rules
        hops = 0
        kind = rules.start
        if isinstance(request, Send):
            source = request.conversation_id
            parent = request.in_reply_to
            branch = self.branches[source]
            if isinstance(request.action, Delegation):
                delivery = self.parent(request, contract.name)
                if not delivery or contract.name not in self.delegates:
                    return Reason.PERMISSION
                if any(
                    s.source == source
                    and s.parent == parent
                    and s.subject == subject
                    and s.branch is None
                    for s in self.sends.values()
                ):
                    return Reason.CONFLICT
                rules = self.delegates[contract.name]
                kind = rules.start
                hops = delivery.hops + 1
            else:
                if reason := self.authorize(request, contract):
                    return reason
                kind = request.action
                rules = branch.rules
                branch_id = source
                hops = branch.hops + 1
                recipient = (
                    Role.RESPONDER
                    if contract.name == branch.requester
                    else Role.REQUESTER
                )
                destination = branch.target(recipient)
        if subject == contract.subject and not rules.one_way:
            return Reason.SELF
        if not self.allows_depth(hops):
            return Reason.HOPS
        if self.turns_exhausted:
            return Reason.TURNS
        message = Envelope(
            task_id=self.id,
            operation_id=request.operation_id,
            conversation_id=branch_id,
            trace_id=self.trace_id,
            sender=contract.name,
            target=subject,
            payload=request.payload,
            kind=kind,
            done=kind in rules.end,
            hops=hops,
            in_reply_to=parent,
        )
        encoded = encode_envelope(message)
        # Bound even the largest recipient projection before dispatch. All names are ASCII.
        if (
            len(subject) > MAX_ROUTE_LENGTH
            or len(contract.subject) > MAX_ROUTE_LENGTH
            or len(encoded) > max_payload
        ):
            raise ProtocolError("message exceeds route limits")
        # Progress can unlock a larger action list when this parent is redelivered.
        overhead = WAKE_CONTEXT_ALLOWANCE
        if not message.done:
            choices = max(
                len(options) for row in rules.rules.values() for options in row.values()
            )
            overhead += choices * (len(destination) + MAX_ACTION_OVERHEAD)
        if len(encoded) + overhead > MAX_ENVELOPE_BYTES:
            raise ProtocolError("message exceeds delivery limits")
        self.sends[operation_key(contract.name, request.operation_id)] = Publication(
            credential_profile=request.credential_profile
            if isinstance(request, Opening)
            else None,
            message_id=message.id,
            sender=contract.name,
            subject=subject,
            digest=envelope_digest(encoded),
            intent=intent,
            kind=kind,
            hops=hops,
            parent=parent,
            branch=branch_id,
            source=source,
            previous=self.branches[source].current if source else None,
        )
        if branch_id:
            self.branches[branch_id].pending = request.operation_id
        return Reserved(message, encoded)

    def confirm(self, step: Publication) -> None:
        if not step.published:
            if step.branch:
                self.branches[step.branch].advance(step)
            step.published = True

    def receipt(
        self, request: Opening | Send, contract: SpawnContract, now: float
    ) -> SendReceipt:
        step = self.sends[operation_key(contract.name, request.operation_id)]
        if step.branch:
            status, actions = self.snapshot(
                self.branches[step.branch], contract, step.parent
            )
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

    def _delivery(
        self, item: Incoming, step: Publication, worker: str
    ) -> tuple[str, Admission | None, UUID | None]:
        message = item.envelope
        key = delivery_key(message.id, worker, item.group, message.target)
        previous = self.deliveries.get(key)
        return key, previous, previous.branch if previous else step.branch

    def refusal(
        self, item: Incoming, step: Publication, worker: str
    ) -> Reason | Duplicate | None:
        _, previous, branch_id = self._delivery(item, step, worker)
        if previous:
            if (
                not item.consumer
                or previous.consumer != item.consumer
                or previous.sequence != item.sequence
            ):
                return Duplicate.COPY
            if previous.attempt >= item.attempt:
                return Duplicate.STALE
        branch = self.branches[branch_id] if branch_id else None
        if branch and not previous:
            to_worker = step.sender == branch.requester
            group = branch.group if to_worker else None
            recipient = branch.responder if to_worker else branch.requester
            if item.group != group or (not group and worker != recipient):
                return Reason.PERMISSION
        requester = branch.requester if branch else step.sender
        rules = branch.rules if branch else self.opening_rules(step)
        if (
            worker == requester
            and (item.group or not step.branch)
            and not rules.one_way
        ):
            return Reason.SELF
        if not previous and self.turns_exhausted:
            return Reason.TURNS
        return None

    def admit(
        self, item: Incoming, step: Publication, contract: SpawnContract
    ) -> Received:
        message = item.envelope
        worker = contract.name
        key, previous, branch_id = self._delivery(item, step, worker)
        if branch_id:
            branch = self.branches[branch_id]
        else:
            rules = self.opening_rules(step)
            branch_id = uuid7()
            branch = Branch(
                requester=step.sender,
                responder=worker,
                group=item.group,
                subject=message.target,
                rules=rules,
                current=step.kind,
                latest=message.id,
                hops=step.hops,
                counts={step.kind: 1},
            )
        if previous:
            self.retries += 1
        self.branches[branch_id] = branch
        if item.group and (
            branch.latest == message.id
            or branch.parents.get(Role.RESPONDER) == message.id
            or branch.current in branch.rules.end
        ):
            branch.responder = worker
        self.deliveries[key] = Admission(
            branch=branch_id,
            consumer=item.consumer,
            sequence=item.sequence,
            attempt=item.attempt,
            worker=worker,
            message_id=message.id,
            hops=message.hops,
        )
        item._admission = self.deliveries[key]
        role = branch.role(worker)
        if role and branch.latest == message.id:
            branch.parents[role] = message.id
        status, actions = self.snapshot(branch, contract, message.id)
        fields = message.model_dump()
        fields["conversation_id"] = branch_id
        return Received(
            **fields,
            delivery_attempt=item.attempt,
            actions=actions,
            status=status,
        )
