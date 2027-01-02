"""Journal management intent before crossing a process boundary."""

from __future__ import annotations

import json
from collections.abc import Callable
from hashlib import sha256
from uuid import UUID

from tachles.contract.protocol import Manage, Received
from tachles.contract.spawn import SpawnContract
from tachles.contract.team import (
    Action,
    Lifetime,
    ManagementResult,
    ManagementStatus,
    SpawnAgent,
    StopAgent,
)
from tachles.contract.trace import TRACE_ID_FIELD
from tachles.sidecar.entries import Finish, Reserve, Retired
from tachles.sidecar.guard import Guard
from tachles.sidecar.state import MutationRecord, Task, operation_key
from tachles.sidecar.tasks import Tasks


class Reservation:
    def __init__(
        self,
        tasks: Tasks | Guard,
        actor: UUID,
        wake: Received,
        request: Manage,
        current: Callable[[], bool],
        name: str,
    ) -> None:
        self.tasks = tasks
        self.name = name
        self.actor = actor
        self.wake = wake
        self.request = request
        self.current = current
        if request.operation_id is None:
            raise ValueError("missing mutation operation")
        self.key = operation_key(actor, request.operation_id)
        self.outcome = ManagementResult(
            result=ManagementStatus.UNCONFIRMED, operation_id=request.operation_id
        )

    def check(self) -> None:
        if not self.current() or not self.tasks.remaining(self.wake.task_id):
            raise ValueError("inactive wake")

    async def reserve(self, limit: int) -> ManagementResult | None:
        self.check()
        args = self.request.arguments
        data = self.request.model_dump(
            mode="json",
            exclude={
                "id": True,
                TRACE_ID_FIELD: True,
                "arguments": {"delivery_attempt"},
            },
        )
        intent = sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()

        def decide(task: Task) -> ManagementResult | Reserve:
            if isinstance(self.tasks, Guard):
                current = task.delivered(
                    self.wake.conversation_id, self.name, self.wake.id
                )
                if (
                    not current
                    or current.attempt != self.wake.delivery_attempt
                    or task.bindings.get(self.name) != self.actor
                    or not task.holding(
                        self.wake.conversation_id, self.name, self.wake.id
                    )
                    or not self.current()
                ):
                    raise ValueError("inactive wake")
            if prior := task.mutations.get(self.key):
                if prior.intent != intent:
                    return ManagementResult(
                        result=ManagementStatus.CONFLICT,
                        operation_id=self.request.operation_id,
                    )
                return prior.outcome or self.outcome
            charged = self.request.action != Action.STOP
            if len(task.mutations) >= (256 if charged else 512):
                raise ValueError("operation limit reached")
            if charged and (
                task.sealed or sum(r.charged for r in task.mutations.values()) >= limit
            ):
                raise ValueError("creation limit reached")
            child = (
                args.name
                if isinstance(args, SpawnAgent) and isinstance(self.tasks, Guard)
                else None
            )
            if child and any(
                record.child == child and not record.outcome
                for record in task.mutations.values()
            ):
                raise ValueError("pending child")
            if isinstance(args, SpawnAgent) and (
                task.turns_exhausted
                or not task.allows_depth(self.wake.hops + 1)
                or args.name in task.bindings
            ):
                raise ValueError("cannot create child")
            return Reserve(
                key=self.key,
                record=MutationRecord(
                    actor=self.actor,
                    intent=intent,
                    action=self.request.action,
                    target=args.launch_id if isinstance(args, StopAgent) else None,
                    charged=charged,
                    child=child,
                ),
            )

        return await self.tasks.mutation(self.wake.task_id, decide)

    async def check_replacement(self, name: str) -> None:
        await self.tasks.mutation(
            self.wake.task_id, lambda task: self._check_binding(task, name)
        )

    def _check_binding(self, task: Task, name: str) -> None:
        target = task.mutations[self.key].target
        if not task.accepts_binding(name, target):
            raise ValueError("stale child")

    async def retired(self, target: UUID, *, defer: bool) -> None:
        fact = Retired(key=self.key, target=target)
        await self.tasks.retired(self.wake.task_id, fact, defer=defer)

    async def finish(self, outcome: ManagementResult) -> ManagementResult:
        await self.tasks.mutation(
            self.wake.task_id, lambda task: Finish(key=self.key, outcome=outcome)
        )
        return outcome

    async def commit(
        self,
        launch: UUID,
        contract: SpawnContract,
        lifetime: Lifetime,
        recursive: bool,
        publish: Callable[[], None],
    ) -> None:
        self.check()

        def decide(task: Task) -> Finish:
            self._check_binding(task, contract.name)
            record = task.mutations[self.key]
            outcome = ManagementResult(
                result=ManagementStatus.OK,
                operation_id=self.request.operation_id,
                name=contract.name,
                subject=contract.subject,
                launch_id=launch,
                previous_launch_id=record.target,
                lifetime=lifetime,
            )
            return Finish(
                key=self.key,
                outcome=outcome,
                inherit=self.name
                if recursive and self.name in task.delegates
                else None,
            )

        outcome = await self.tasks.mutation(self.wake.task_id, decide, publish=publish)
        if outcome:
            self.outcome = outcome
