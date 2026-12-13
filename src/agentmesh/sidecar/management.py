"""Bind privileged calls to the connection's original wake."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from uuid import UUID

from agentmesh.contract.protocol import Manage, Managed, Received
from agentmesh.contract.team import Action, ManagementResult, ManagementStatus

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

    def allows(self, task_id: UUID) -> bool:
        return self.ready and (self.task_id is None or self.task_id == task_id)


async def manage(
    request: Manage,
    authority: Authority | None,
    wake: Received | None,
    current: Callable[[], bool],
) -> Managed:
    args = request.arguments
    result = ManagementResult(
        result=ManagementStatus.DENIED, operation_id=request.operation_id
    )
    if (
        wake
        and current()
        and authority
        and authority.allows(wake.task_id)
        and request.action in authority.actions
        and args.conversation_id == wake.conversation_id
        and args.in_reply_to == wake.id
        and args.delivery_attempt == wake.delivery_attempt
    ):
        result = await authority.handle(request, wake, current)
    logger.info(
        "management actor=%s action=%s task=%s operation=%s correlation=%s target=%s launch=%s result=%s",
        authority.launch_id if authority else None,
        request.action,
        wake.task_id if wake else None,
        request.operation_id,
        request.correlation_id,
        getattr(args, "launch_id", None),
        result.launch_id,
        result.result,
    )
    return Managed(id=request.id, correlation_id=request.correlation_id, receipt=result)
