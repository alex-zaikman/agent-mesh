"""Bind privileged calls to the connection's original wake."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from uuid import UUID

from agentmesh.contract.approval import Consent, Proposal, Verdict
from agentmesh.contract.protocol import Ask, Decided, Manage, Managed, Received
from agentmesh.contract.team import (
    Action,
    ListAgents,
    ManagementResult,
    ManagementStatus,
)
from agentmesh.contract.trace import new_trace_id
from agentmesh.logs.context import bind_trace
from agentmesh.sidecar.notices import Notice

logger = logging.getLogger(__name__)

type Handler = Callable[
    [Manage, Received, Callable[[], bool]], Awaitable[ManagementResult]
]


@dataclass
class Authority:
    actions: frozenset[Action]
    handle: Handler
    task_id: UUID | None = None
    launch_id: UUID | None = None
    ready: bool = False
    deadline: float | None = None
    wake: Received | None = None
    after_wake: Notice | None = None
    connected: Callable[[], bool] | None = None
    approve: (
        Callable[[Proposal, Received, Callable[[], bool]], Awaitable[Verdict]] | None
    ) = None

    def matches(self, args: ListAgents, wake: Received) -> bool:
        return (
            self.allows(wake.task_id)
            and args.conversation_id == wake.conversation_id
            and args.in_reply_to == wake.id
            and args.delivery_attempt == wake.delivery_attempt
        )

    def allows(self, task_id: UUID) -> bool:
        return (
            self.ready
            and (not self.connected or self.connected())
            and (self.task_id is None or self.task_id == task_id)
        )


async def ask(
    request: Ask,
    authority: Authority | None,
    wake: Received | None,
    current: Callable[[], bool],
) -> Decided:
    identity = new_trace_id()
    proposal = request.arguments
    result = Verdict.UNAVAILABLE
    if (
        authority
        and authority.approve
        and wake
        and authority.launch_id
        and authority.matches(proposal, wake)
        and current()
    ):
        identity = wake.trace_id
        with bind_trace(identity):
            result = await authority.approve(proposal, wake, current)
        if not current() or not authority.allows(wake.task_id):
            result = Verdict.UNAVAILABLE
    return Decided(
        id=request.id,
        trace_id=identity,
        receipt=Consent(operation_id=request.operation_id, result=result),
    )


async def manage(
    request: Manage,
    authority: Authority | None,
    wake: Received | None,
    current: Callable[[], bool],
) -> Managed:
    identity = new_trace_id()
    args = request.arguments
    result = ManagementResult(
        result=ManagementStatus.DENIED, operation_id=request.operation_id
    )
    if (
        wake
        and current()
        and authority
        and authority.matches(args, wake)
        and request.action in authority.actions
    ):
        identity = wake.trace_id
        with bind_trace(identity):
            result = await authority.handle(request, wake, current)
    logger.info(
        "management actor=%s action=%s task=%s operation=%s trace=%s target=%s launch=%s result=%s",
        authority.launch_id if authority else None,
        request.action,
        wake.task_id if wake else None,
        request.operation_id,
        identity,
        getattr(args, "launch_id", None),
        result.launch_id,
        result.result,
    )
    return Managed(id=request.id, trace_id=identity, receipt=result)
