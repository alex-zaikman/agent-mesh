"""Keep task authority and the history needed to decide the next step."""

from __future__ import annotations

from hashlib import sha256
from uuid import UUID, uuid7

from pydantic import BaseModel, Field

from agentmesh.contract.conversation import (
    MAX_KIND_LENGTH,
    Action,
    Budget,
    Conversation,
    Role,
    Status,
)
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES, Envelope, encode_envelope
from agentmesh.contract.errors import ProtocolError, SendRefused
from agentmesh.contract.protocol import Reason, Received, Send, SendReceipt
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import agent_subject

# Limit repeated destinations in action snapshots passed through the environment.
MAX_ROUTE_LENGTH = 1024
WAKE_CONTEXT_ALLOWANCE = 256
MAX_ACTION_OVERHEAD = (
    len(Action(kind="x" * MAX_KIND_LENGTH, target="").model_dump_json()) + 1
)  # Separator between actions.


class Opening(BaseModel):
    requester: str
    target: str
    conversation: Conversation
    budget: Budget
    delegates: dict[str, Conversation]
    correlation_id: UUID
    operation_id: UUID
    payload: str


def operation_key(sender: str, operation: UUID) -> str:
    return f"{sender}:{operation}"


class Publication(BaseModel):
    """Keep digests instead of the message body."""

    message_id: UUID
    sender: str
    subject: str
    digest: str
    intent: str
    kind: str
    hops: int
    parent: UUID | None
    branch: UUID | None
    source: UUID | None
    published: bool = False
    storage_refused: bool = False


class Branch(BaseModel):
    requester: str
    responder: str
    group: str | None
    subject: str
    rules: Conversation
    current: str
    latest: UUID
    hops: int
    counts: dict[str, int]
    parents: dict[Role, UUID] = Field(default_factory=dict)
    pending: UUID | None = None

    def proposal(self) -> Branch:
        return self.model_copy(
            update={"parents": self.parents.copy(), "counts": self.counts.copy()}
        )

    def role(self, name: str) -> Role | None:
        if name == self.responder:
            return "responder"
        if name == self.requester:
            return "requester"
        return None

    def target(self, role: Role) -> str:
        if role == "responder":
            return agent_subject(self.requester)
        return self.subject if self.group else agent_subject(self.responder)

    def advance(self, step: Publication) -> None:
        # A pooled responder may be replaced while its publication is in flight.
        actor: Role = "requester" if step.sender == self.requester else "responder"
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


class Admission(BaseModel):
    branch: UUID
    consumer: str | None
    sequence: int | None
    attempt: int
    worker: str
    message_id: UUID
    hops: int


class Incoming(BaseModel):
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


class Task(BaseModel):
    id: UUID
    created: float
    budget: Budget
    rules: Conversation
    delegates: dict[str, Conversation]
    branches: dict[UUID, Branch] = Field(default_factory=dict)
    sends: dict[str, Publication] = Field(default_factory=dict)
    deliveries: dict[str, Admission] = Field(default_factory=dict)
    refusals: dict[Reason, int] = Field(default_factory=dict)
    retries: int = 0
    wakes: int = 0

    @property
    def deadline(self) -> float:
        return self.created + self.budget.timeout

    @property
    def turns_exhausted(self) -> bool:
        return len(self.deliveries) >= self.budget.turns

    def proposal(self) -> Task:
        """Isolate reservation and admission changes from the rollback snapshot."""
        return self.model_copy(
            update={
                "sends": self.sends.copy(),
                "deliveries": self.deliveries.copy(),
                "refusals": self.refusals.copy(),
                "branches": {
                    key: branch.proposal() for key, branch in self.branches.items()
                },
            }
        )

    def snapshot(
        self, branch: Branch, contract: SpawnContract
    ) -> tuple[Status, tuple[Action, ...]]:
        role = branch.role(contract.name)
        if role is None:
            return Status.WAITING, ()
        decision = branch.rules.evaluate(branch.current, branch.counts, role)
        if not decision.kinds:
            return decision.status, ()
        if branch.hops >= self.budget.hops or self.turns_exhausted:
            return Status.EXHAUSTED, ()
        if role not in branch.parents or branch.pending is not None:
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

    def authorize(
        self, request: Send, contract: SpawnContract, subject: str
    ) -> Reason | None:
        branch = self.branches[request.conversation_id]
        role = branch.role(contract.name)
        if role is None:
            return Reason.UNKNOWN
        if branch.target(role) != subject:
            return Reason.PERMISSION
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
        if request.kind not in decision.kinds:
            return Reason.KIND
        return None

    def reserve(
        self,
        request: Opening | Send,
        contract: SpawnContract,
        subject: str,
        intent: str,
        max_payload: int,
    ) -> Envelope | Reason:
        parent = branch_id = source = None
        rules = self.rules
        hops = 0
        kind = rules.start
        if isinstance(request, Send):
            source = request.conversation_id
            parent = request.in_reply_to
            branch = self.branches[source]
            if request.child:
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
                if reason := self.authorize(request, contract, subject):
                    return reason
                assert request.kind is not None
                kind = request.kind
                rules = branch.rules
                branch_id = source
                hops = branch.hops + 1
        if subject == contract.subject and rules.start not in rules.end:
            return Reason.SELF
        if hops > self.budget.hops:
            return Reason.HOPS
        if self.turns_exhausted:
            return Reason.TURNS
        message = Envelope(
            task_id=self.id,
            operation_id=request.operation_id,
            conversation_id=branch_id,
            correlation_id=request.correlation_id,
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
        destination = contract.subject
        if branch_id and self.branches[branch_id].group:
            destination = self.branches[branch_id].subject
        choices = max(rules.rules.get(kind, {}).values(), key=len, default=())
        # Reserve the extra context fields and worst case action JSON for a daemon wake.
        overhead = WAKE_CONTEXT_ALLOWANCE + len(choices) * (
            len(destination) + MAX_ACTION_OVERHEAD
        )
        if len(encoded) + overhead > MAX_ENVELOPE_BYTES:
            raise ProtocolError("message exceeds delivery limits")
        self.sends[operation_key(contract.name, request.operation_id)] = Publication(
            message_id=message.id,
            sender=contract.name,
            subject=subject,
            digest=sha256(encoded).hexdigest(),
            intent=intent,
            kind=kind,
            hops=hops,
            parent=parent,
            branch=branch_id,
            source=source,
        )
        if branch_id:
            self.branches[branch_id].pending = request.operation_id
        return message

    def confirm(self, step: Publication) -> None:
        if not step.published:
            if step.branch:
                self.branches[step.branch].advance(step)
            step.published = True

    def receipt(self, request: Opening | Send, contract: SpawnContract) -> SendReceipt:
        step = self.sends[operation_key(contract.name, request.operation_id)]
        if step.branch:
            status, actions = self.snapshot(self.branches[step.branch], contract)
        else:
            status = (
                Status.CLOSED
                if step.kind in self.opening_rules(step).end
                else Status.WAITING
            )
            actions = ()
        return SendReceipt(
            message_id=step.message_id,
            correlation_id=request.correlation_id,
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

    def observe(self, item: Incoming) -> Publication | None:
        message = item.envelope
        step = self.sends.get(operation_key(message.sender, message.operation_id))
        if not step or item.digest != step.digest:
            return None
        self.confirm(step)
        return step

    def admit(
        self, item: Incoming, step: Publication, contract: SpawnContract
    ) -> Received | Reason | None:
        message = item.envelope
        worker = contract.name
        key = delivery_key(message.id, worker, item.group, message.target)
        previous = self.deliveries.get(key)
        if previous:
            if (
                not item.consumer
                or previous.consumer != item.consumer
                or previous.sequence != item.sequence
                or previous.attempt >= item.attempt
            ):
                return None
            branch_id = previous.branch
            branch = self.branches[branch_id]
        elif step.branch:
            branch_id = step.branch
            branch = self.branches[branch_id]
            to_worker = step.sender == branch.requester
            group = branch.group if to_worker else None
            recipient = branch.responder if to_worker else branch.requester
            if item.group != group or (not group and worker != recipient):
                return Reason.PERMISSION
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
        if (
            worker == branch.requester
            and (item.group or not step.branch)
            and branch.rules.start not in branch.rules.end
        ):
            return Reason.SELF
        if previous:
            self.retries += 1
        elif self.turns_exhausted:
            return Reason.TURNS
        self.branches[branch_id] = branch
        if item.group and (
            branch.latest == message.id or branch.parents.get("responder") == message.id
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
        role = branch.role(worker)
        if role and branch.latest == message.id:
            branch.parents[role] = message.id
        status, actions = self.snapshot(branch, contract)
        if not role or branch.parents.get(role) != message.id:
            actions = ()
            if status == Status.READY:
                status = Status.WAITING
        fields = message.model_dump()
        fields["conversation_id"] = branch_id
        return Received(
            **fields,
            delivery_attempt=item.attempt,
            actions=actions,
            status=status,
        )
