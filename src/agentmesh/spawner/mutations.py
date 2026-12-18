"""Journal management intent before crossing a process boundary."""

from __future__ import annotations

import json
from collections.abc import Callable
from hashlib import sha256
from uuid import UUID

from agentmesh.contract.protocol import Manage, Received
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.team import (
    Action,
    Lifetime,
    ManagementResult,
    ManagementStatus,
    SpawnAgent,
    StopAgent,
)
from agentmesh.contract.trace import TRACE_ID_FIELD
from agentmesh.sidecar.state import MutationRecord, Task
from agentmesh.sidecar.tasks import Tasks


class Reservation:
    def __init__(
        self,
        tasks: Tasks,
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
        self.key = f"{actor}:{request.operation_id}"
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
        async with self.tasks.mutation(self.wake.task_id) as task:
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
            if isinstance(args, SpawnAgent) and (
                task.turns_exhausted
                or not task.allows_depth(self.wake.hops + 1)
                or args.name in task.bindings
            ):
                raise ValueError("cannot create child")
            task.mutations[self.key] = MutationRecord(
                actor=self.actor,
                intent=intent,
                action=self.request.action,
                target=args.launch_id if isinstance(args, StopAgent) else None,
                charged=charged,
            )
        return None

    async def check_replacement(self, name: str) -> None:
        async with self.tasks.mutation(self.wake.task_id) as task:
            self._check_binding(task, name)

    def _check_binding(self, task: Task, name: str) -> None:
        target = task.mutations[self.key].target
        if task.sealed or task.bindings.get(name, target) != target:
            raise ValueError("stale child")

    async def retired(self) -> None:
        async with self.tasks.mutation(self.wake.task_id) as task:
            task.mutations[self.key] = task.mutations[self.key].model_copy(
                update={"phase": "retired"}
            )

    def _complete(self, task: Task, outcome: ManagementResult) -> None:
        record = task.mutations[self.key]
        task.mutations[self.key] = record.model_copy(
            update={
                "outcome": outcome,
                "phase": "finished",
                "charged": record.charged
                and (
                    record.phase == "retired"
                    or outcome.result != ManagementStatus.DENIED
                ),
            }
        )

    async def finish(self, outcome: ManagementResult) -> ManagementResult:
        async with self.tasks.mutation(self.wake.task_id) as task:
            self._complete(task, outcome)
        return outcome

    async def commit(
        self,
        launch: UUID,
        contract: SpawnContract,
        lifetime: Lifetime,
        recursive: bool,
        publish: Callable[[], None],
    ) -> None:
        """Publish only after the binding and the replay receipt share a commit."""
        self.check()
        async with self.tasks.mutation(self.wake.task_id, publish=publish) as task:
            self._check_binding(task, contract.name)
            record = task.mutations[self.key]
            task.bindings[contract.name] = launch
            if recursive and self.name in task.delegates:
                task.delegates.setdefault(contract.name, task.delegates[self.name])
            outcome = ManagementResult(
                result=ManagementStatus.OK,
                operation_id=self.request.operation_id,
                name=contract.name,
                subject=contract.subject,
                launch_id=launch,
                previous_launch_id=record.target,
                lifetime=lifetime,
            )
            self._complete(task, outcome)
        self.outcome = outcome
