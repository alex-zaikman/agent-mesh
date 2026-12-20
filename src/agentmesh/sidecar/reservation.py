"""Authorize and size a proposed publication before recording it on the task."""

from __future__ import annotations

import json
from dataclasses import dataclass
from hashlib import sha256
from uuid import UUID

from agentmesh.contract.conversation import (
    MAX_KIND_LENGTH,
    Action,
    Conversation,
    CustomKind,
    MessageKind,
    Role,
)
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES, Envelope, encode_envelope
from agentmesh.contract.errors import ProtocolError, SendRefused
from agentmesh.contract.protocol import Delegation, Reason, Send
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.trace import TRACE_ID_FIELD
from agentmesh.sidecar.state import (
    Opening,
    Publication,
    Reserved,
    Task,
    envelope_digest,
    operation_key,
)

# Limit repeated destinations in action snapshots passed through the environment.
MAX_ROUTE_LENGTH = 1024
WAKE_CONTEXT_ALLOWANCE = 256
MAX_ACTION_OVERHEAD = (
    len(Action(kind=CustomKind("x" * MAX_KIND_LENGTH), target="").model_dump_json()) + 1
)  # Separator between actions.


def send_intent(request: Opening | Send) -> str:
    """Ignore mapping order on replay, preserving choice order and payload text."""
    exclude = {"id", TRACE_ID_FIELD}
    if isinstance(request, Opening):
        if request.credential_profile is None:
            exclude.add("credential_profile")
        fields = request.model_dump(mode="json", exclude=exclude)
        data = json.dumps(fields, sort_keys=True, ensure_ascii=False)
    else:
        data = request.model_dump_json(exclude=exclude)
    return sha256(data.encode()).hexdigest()


def send_subject(
    request: Opening | Send, contract: SpawnContract, task: Task | None
) -> str | Reason:
    """Recheck the caller and destination even when replaying a receipt."""
    if isinstance(request, Opening):
        target = request.target
    else:
        if task is None:
            return Reason.UNKNOWN
        branch = task.branches[request.conversation_id]
        role = branch.role(contract.name)
        if role is None:
            return Reason.UNKNOWN
        target = (
            request.action.delegate_to
            if isinstance(request.action, Delegation)
            else branch.target(role)
        )
    try:
        return contract.send_subject(target)
    except SendRefused:
        return Reason.PERMISSION


@dataclass(frozen=True, slots=True)
class Route:
    rules: Conversation
    kind: MessageKind
    destination: str
    hops: int = 0
    branch: UUID | None = None


def _delegate(
    task: Task, request: Send, contract: SpawnContract, subject: str
) -> Route | Reason:
    delivery = task.parent(request, contract.name)
    rules = task.delegates.get(contract.name)
    if not delivery:
        return Reason.PERMISSION
    if rules is None:
        return Reason.GRANT
    if any(
        step.source == request.conversation_id
        and step.parent == request.in_reply_to
        and step.subject == subject
        and step.branch is None
        for step in task.sends.values()
    ):
        return Reason.CONFLICT
    return Route(rules, rules.start, contract.subject, delivery.hops + 1)


def _route(
    task: Task, request: Opening | Send, contract: SpawnContract, subject: str
) -> Route | Reason:
    match request:
        case Opening():
            return Route(task.rules, task.rules.start, contract.subject)
        case Send(action=Delegation()):
            return _delegate(task, request, contract, subject)
        case Send(action=str() as kind):
            if reason := task.authorize(request, contract):
                return reason
            branch = task.branches[request.conversation_id]
            recipient = (
                Role.RESPONDER if contract.name == branch.requester else Role.REQUESTER
            )
            return Route(
                branch.rules,
                kind,
                branch.target(recipient),
                branch.hops + 1,
                request.conversation_id,
            )
        case _:
            return Reason.KIND


def _grant_overhead(task: Task) -> int:
    """Reserve the largest grant a recipient of this task may be shown."""
    return max(
        (len(grant.model_dump_json().encode()) for grant in task.delegates.values()),
        default=0,
    )


def _encode(
    message: Envelope,
    route: Route,
    sender_subject: str,
    max_payload: int,
    task: Task,
) -> bytes:
    encoded = encode_envelope(message)
    if (
        len(message.target) > MAX_ROUTE_LENGTH
        or len(sender_subject) > MAX_ROUTE_LENGTH
        or len(encoded) > max_payload
    ):
        raise ProtocolError("message exceeds route limits")
    # Progress can unlock a larger action list on redelivery.
    overhead = WAKE_CONTEXT_ALLOWANCE + _grant_overhead(task)
    if not message.done:
        choices = max(
            len(options)
            for row in route.rules.rules.values()
            for options in row.values()
        )
        overhead += choices * (len(route.destination) + MAX_ACTION_OVERHEAD)
    if len(encoded) + overhead > MAX_ENVELOPE_BYTES:
        raise ProtocolError("message exceeds delivery limits")
    return encoded


def reserve_publication(
    task: Task,
    request: Opening | Send,
    contract: SpawnContract,
    subject: str,
    intent: str,
    max_payload: int,
) -> Reserved | Reason:
    route = _route(task, request, contract, subject)
    if isinstance(route, Reason):
        return route
    if subject == contract.subject and not route.rules.one_way:
        return Reason.SELF
    if not task.allows_depth(route.hops):
        return Reason.HOPS
    if task.turns_exhausted:
        return Reason.TURNS
    source = request.conversation_id if isinstance(request, Send) else None
    message = Envelope(
        task_id=task.id,
        operation_id=request.operation_id,
        conversation_id=route.branch,
        trace_id=task.trace_id,
        sender=contract.name,
        target=subject,
        payload=request.payload,
        kind=route.kind,
        done=route.kind in route.rules.end,
        hops=route.hops,
        in_reply_to=request.in_reply_to if isinstance(request, Send) else None,
    )
    encoded = _encode(message, route, contract.subject, max_payload, task)
    task.sends[operation_key(contract.name, request.operation_id)] = Publication(
        credential_profile=request.credential_profile
        if isinstance(request, Opening)
        else None,
        message_id=message.id,
        sender=contract.name,
        subject=subject,
        digest=envelope_digest(encoded),
        intent=intent,
        kind=route.kind,
        hops=route.hops,
        parent=message.in_reply_to,
        branch=route.branch,
        source=source,
        previous=task.branches[source].current if source else None,
    )
    if route.branch:
        task.branches[route.branch].pending = request.operation_id
    return Reserved(message, encoded)
