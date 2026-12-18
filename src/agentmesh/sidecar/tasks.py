"""Serialize trusted task decisions without holding a transaction across I/O."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Mapping
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from functools import partial
from hashlib import sha256
from pathlib import Path
from time import perf_counter, time
from uuid import UUID, uuid7

from pydantic import BaseModel

from agentmesh.bridge.errors import BridgeClosed, RemoteFailure, SendUnconfirmed
from agentmesh.contract import presets
from agentmesh.contract.conversation import (
    DEFAULT_CEILING,
    Budget,
    Conversation,
    Status,
)
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES, Envelope, payload_text
from agentmesh.contract.errors import SendRefused
from agentmesh.contract.protocol import (
    STORAGE_REFUSED,
    Delegation,
    Failure,
    FailureCode,
    Reason,
    Received,
    Refused,
    Send,
    SendReceipt,
    Sent,
    StorageRefused,
)
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import agent_subject
from agentmesh.credentials.grants import Grant
from agentmesh.database.tasks import Journal, JournalUnavailable, finish, open_journal
from agentmesh.logs.context import current_correlation_id
from agentmesh.runtimes.lifecycle import join_shutdown
from agentmesh.sidecar.management import Authority
from agentmesh.sidecar.notices import Notice, NoticeKind
from agentmesh.sidecar.state import (
    Duplicate,
    Incoming,
    Opening,
    Reserved,
    Task,
    operation_key,
)

logger = logging.getLogger(__name__)

PRUNE_INTERVAL = 30

type Outcome = Sent | StorageRefused | Failure
type Publisher = Callable[[Opening], Awaitable[Outcome]]


@dataclass(frozen=True)
class Preparation:
    remaining: float
    profile: str | None = None


@dataclass(frozen=True)
class Handoff:
    grant: Grant | None
    start: Callable[[Received], bool]

    def matches(self, profile: str, task: UUID, worker: str) -> bool:
        return (
            self.grant is not None
            and self.grant.profile == profile
            and self.grant.binding.task_id == str(task)
            and self.grant.binding.agent_id == worker
        )


class ProfileRefused(Refused):
    """Explain a host-only profile refusal without extending bridge frames."""

    detail: str


def request_id(request: Opening | Send) -> int:
    """Use zero for a trusted start with no socket request."""
    return request.id if isinstance(request, Send) else 0


def _pending(request: Opening | Send) -> SendUnconfirmed:
    return SendUnconfirmed(
        BridgeClosed("confirmation pending"),
        request.correlation_id,
        request.operation_id,
    )


def _conversation_id(request: Opening | Send) -> UUID | None:
    return request.conversation_id if isinstance(request, Send) else None


def _intent(request: Opening | Send) -> str:
    """Ignore mapping order on replay, preserving choice order and payload text."""
    exclude = {"id", "correlation_id"}
    if isinstance(request, Opening):
        if request.credential_profile is None:
            exclude.add("credential_profile")
        fields = request.model_dump(mode="json", exclude=exclude)
        data = json.dumps(fields, sort_keys=True, ensure_ascii=False)
    else:
        data = request.model_dump_json(exclude=exclude)
    return sha256(data.encode()).hexdigest()


def _subject(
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


type MessageObserver = Callable[[str, Received], None]


class Tasks:
    def __init__(
        self,
        journal: Journal,
        clock: Callable[[], float],
        default: Conversation,
        budget: Budget,
        ceiling: Budget,
        on_message: MessageObserver | None = None,
    ) -> None:
        self._on_message = on_message
        self.remotes: dict[str, tuple[str, str, str, str]] = {}
        self.authorities: dict[str, Authority] = {}
        self._journal = journal
        self._clock = clock
        self._default = default
        self._budget = Budget().resolve(budget, ceiling)
        self._ceiling = ceiling
        self._publishers: dict[str, tuple[Publisher, frozenset[str]]] = {}
        self._tasks: dict[UUID, Task] = {}
        self._branches: dict[UUID, UUID] = {}
        self._dirty: set[UUID] = set()
        self._lock = asyncio.Lock()
        self._next_expiry = float("inf")

    async def seal(self, key: UUID) -> None:
        """Keep the task closed even when its final write must be retried."""
        async with self._lock:
            task = self._tasks.get(key)
            if task is not None and not task.expired(self._clock()):
                task.sealed = True
                self._dirty.add(key)
                await self._save(task)

    @asynccontextmanager
    async def mutation(
        self, key: UUID, *, publish: Callable[[], None] | None = None
    ) -> AsyncGenerator[Task]:
        async with self._lock:
            prior = self._tasks.get(key)
            if prior is None or prior.expired(self._clock()):
                raise ValueError("task expired")
            proposal = prior.proposal()
            yield proposal
            if proposal != prior:
                await self._save_proposal(proposal, prior)
                if publish:
                    try:
                        publish()
                    except BaseException:
                        await self._undo(key, prior)
                        raise

    def remaining(self, key: UUID) -> float:
        task = self._tasks.get(key)
        return max(0, task.deadline - self._clock()) if task else 0

    def unfinished(self, requester: str) -> bool:
        """Detect surviving, unsealed openings before a new host takes over."""
        return any(
            not task.sealed
            and not task.expired(self._clock())
            and operation_key(requester, task.id) in task.sends
            for task in self._tasks.values()
        )

    def approval_window(self, key: UUID) -> float:
        task = self._tasks.get(key)
        if not task or task.sealed or task.turns_exhausted:
            return 0
        for branch in task.branches.values():
            if branch.rules == task.rules and branch.current in branch.rules.end:
                return 0
        return self.remaining(key)

    def bound(self, key: UUID, name: str, launch: UUID) -> bool:
        task = self._tasks.get(key)
        return bool(task and task.bindings.get(name) == launch)

    def live_remote(self, name: str, wake: Received, *, consent: bool = False) -> bool:
        task = self._tasks.get(wake.task_id)
        if (
            not task
            or not self._allows(name, task.id, task)
            or not self.remaining(task.id)
        ):
            return False
        branch = task.branches.get(wake.conversation_id)
        return bool(
            branch
            and branch.responder == name
            and branch.requester == wake.sender
            and (
                not consent
                or (
                    branch.current not in branch.rules.end
                    and not branch.pending
                    and self.approval_window(task.id) > 0
                )
            )
        )

    async def confirm_remote(self, name: str, wake: Received) -> bool:
        async with self._lock:
            return self.live_remote(name, wake, consent=True)

    def _route(self, task: Task, subject: str, sender: str) -> bool:
        destination = next(
            (name for name in self.remotes if agent_subject(name) == subject), None
        )
        if not destination:
            return True
        auth = self.authorities.get(destination)
        if (
            not auth
            or not auth.launch_id
            or not auth.connected
            or not auth.allows(task.id)
            or task.sealed
            or self.remotes[destination][0] != sender
        ):
            return False
        return task.bindings.setdefault(destination, auth.launch_id) == auth.launch_id

    def _allows(self, name: str, key: UUID, task: Task | None) -> bool:
        authority = self.authorities.get(name)
        if name in self.remotes and (
            not task
            or task.sealed
            or name not in task.bindings
            or not authority
            or not authority.connected
        ):
            return False
        if authority and not authority.allows(key):
            return False
        if task and name in task.bindings:
            return bool(authority and authority.launch_id == task.bindings[name])
        return True

    @contextmanager
    def register(
        self, name: str, publish: Publisher, profiles: frozenset[str] = frozenset()
    ) -> Generator[None]:
        if name in self._publishers:
            raise ValueError("duplicate live requester")
        self._publishers[name] = publish, profiles
        try:
            yield
        finally:
            del self._publishers[name]

    def _profile_error(self, name: str, profile: str) -> str | None:
        entry = self._publishers.get(name)
        if entry is None:
            return "Select a running worker by name."
        if not entry[1]:
            return "Select a dedicated worker with configured credential profiles."
        if profile not in entry[1]:
            return "Check the profile name against the worker's configured profiles."
        return None

    async def start_task(
        self,
        requester: str,
        target: str,
        payload: str | BaseModel,
        *,
        conversation: Conversation | None = None,
        budget: Budget | None = None,
        delegates: Mapping[str, Conversation] | None = None,
        credential_profile: str | None = None,
        operation_id: UUID | None = None,
    ) -> SendReceipt | Refused:
        """Start through the live requester's sidecar from the trusted host."""
        request = Opening(
            requester=requester,
            target=target,
            payload=payload_text(payload),
            conversation=conversation or self._default,
            budget=self._budget.resolve(budget, self._ceiling),
            delegates={} if delegates is None else delegates,
            credential_profile=credential_profile,
            operation_id=operation_id or uuid7(),
            correlation_id=current_correlation_id() or uuid7(),
        )
        result = await self._publishers[requester][0](request)
        if isinstance(result, Failure):
            raise RemoteFailure(
                result.code,
                result.detail,
                request.correlation_id,
                operation_id=request.operation_id,
            )
        if isinstance(result, StorageRefused):
            raise RemoteFailure(
                FailureCode.STORAGE_REFUSED,
                STORAGE_REFUSED,
                request.correlation_id,
                message_id=result.message_id,
                operation_id=request.operation_id,
            )
        return result.receipt

    async def restore(self) -> None:
        for value in await finish(self._journal.read):
            task = Task.model_validate_json(value)
            self._remember(task)
        await self.prune()

    def _remember(self, task: Task) -> None:
        self._tasks[task.id] = task
        self._dirty.discard(task.id)
        self._branches.update(dict.fromkeys(task.branches, task.id))
        self._next_expiry = min(self._next_expiry, task.deadline)

    def summary(self, task: Task) -> None:
        logger.info(
            "task summary",
            extra={
                "task_id": str(task.id),
                "rule": task.rules.name,
                "sends": sum(s.published for s in task.sends.values()),
                "refusals": dict(task.refusals),
                "turns": len(task.deliveries),
                "remaining": task.budget.turns - len(task.deliveries),
                "retries": task.retries,
                "wakes": task.wakes,
                "elapsed": self._clock() - task.created,
            },
        )

    async def prune(self) -> None:
        now = self._clock()
        if now < self._next_expiry:
            return
        for key, task in list(self._tasks.items()):
            if task.expired(now):
                await finish(partial(self._journal.expire, key, *task.timing))
                self.summary(task)
                del self._tasks[key]
                self._dirty.discard(key)
                for branch in task.branches:
                    del self._branches[branch]
        self._next_expiry = min(
            (t.deadline for t in self._tasks.values()), default=float("inf")
        )

    async def _persist(self, task: Task) -> None:
        await finish(
            partial(
                self._journal.write,
                task.id,
                task.correlation_id,
                task.model_dump_json(),
            )
        )

    async def _save(self, task: Task) -> None:
        await self._persist(task)
        self._remember(task)

    async def _save_proposal(self, task: Task, prior: Task | None) -> None:
        try:
            await self._save(task)
        except asyncio.CancelledError:
            await self._undo(task.id, prior)
            raise

    async def _undo(self, key: UUID, prior: Task | None) -> None:
        # A disconnect must not separate the journal rollback from the live index.
        await join_shutdown(asyncio.create_task(self._restore_prior(key, prior)))

    async def _restore_prior(self, key: UUID, prior: Task | None) -> None:
        if prior is not None:
            removed = self._tasks[key].branches.keys() - prior.branches.keys()
            await self._save(prior)
            for branch in removed:
                self._branches.pop(branch, None)
        else:
            await finish(partial(self._journal.remove, key))
            self._tasks.pop(key, None)

    async def _replay(
        self, task: Task, request: Opening | Send, contract: SpawnContract, intent: str
    ) -> Outcome | Reason | None:
        existing = task.sends.get(operation_key(contract.name, request.operation_id))
        if not existing:
            return Reason.CONFLICT if isinstance(request, Opening) else None
        if existing.intent != intent:
            return Reason.CONFLICT
        if task.id in self._dirty:
            # A prior confirmation may have reached memory while the store was down.
            try:
                await self._save(task)
            except JournalUnavailable as error:
                raise _pending(request) from error
        index = request_id(request)
        if existing.storage_refused:
            return StorageRefused(
                id=index,
                operation_id=request.operation_id,
                message_id=existing.message_id,
            )
        if existing.published:
            return Sent(
                id=index, receipt=task.receipt(request, contract, self._clock())
            )
        raise _pending(request)

    async def _refuse(
        self,
        request: Opening | Send,
        contract: SpawnContract,
        code: Reason,
        task: Task | None,
        started: float,
    ) -> Sent:
        branch = _conversation_id(request)
        actions = ()
        task_id = None
        used = limit = None
        if task:
            task.record_refusal(code)
            if (
                isinstance(request, Send)
                and branch
                and task.branches[branch].role(contract.name)
            ):
                current = task.branches[branch]
                task_id = task.id
                if code != Reason.EXPIRED:
                    _, actions = task.snapshot(current, contract, request.in_reply_to)
                if code == Reason.EXHAUSTED and not isinstance(
                    request.action, Delegation
                ):
                    used, limit = current.exhausted_usage(request.action)
                if code == Reason.TURNS:
                    used, limit = task.turn_usage
                if code == Reason.HOPS:
                    used, limit = task.hop_usage(current)
                if code == Reason.EXPIRED:
                    used, limit = self._elapsed(task.timing)
            if task.id in self._tasks:
                await self._save(task)
        self._record(
            task, branch, contract, request, code, started, used=used, limit=limit
        )
        return Sent(
            id=request_id(request),
            receipt=Refused(
                code=code,
                operation_id=request.operation_id,
                correlation_id=request.correlation_id,
                conversation_id=branch,
                task_id=task_id,
                actions=actions,
                used=used,
                limit=limit,
            ),
        )

    async def reserve(
        self,
        request: Opening | Send,
        contract: SpawnContract,
        active: Callable[[], bool],
        max_payload: int = MAX_ENVELOPE_BYTES,
    ) -> Reserved | Outcome:
        started = perf_counter()
        branch = _conversation_id(request)
        operation = request.operation_id
        intent = _intent(request)
        async with self._lock:
            key = self._branches.get(branch) if branch else operation
            prior = self._tasks.get(key) if key else None
            if not active():
                raise BridgeClosed("requester stopped")
            if key and not self._allows(contract.name, key, prior):
                return await self._refuse(
                    request, contract, Reason.PERMISSION, prior, started
                )
            subject = _subject(request, contract, prior)
            if isinstance(subject, Reason):
                return await self._refuse(request, contract, subject, prior, started)
            if prior:
                if prior.expired(self._clock()):
                    return await self._refuse(
                        request, contract, Reason.EXPIRED, prior, started
                    )
                replay = await self._replay(prior, request, contract, intent)
                if isinstance(replay, Reason):
                    return await self._refuse(request, contract, replay, prior, started)
                if replay:
                    self._record(prior, branch, contract, request, "replay", started)
                    return replay
                task = prior.proposal()
            else:
                # Only a trusted opener can resolve a destination without a task.
                assert isinstance(request, Opening)
                if await finish(partial(self._journal.expiry, operation)):
                    return await self._refuse(
                        request, contract, Reason.EXPIRED, None, started
                    )
                if request.credential_profile is not None:
                    detail = self._profile_error(
                        request.target, request.credential_profile
                    )
                    if detail:
                        denied = await self._refuse(
                            request, contract, Reason.PERMISSION, None, started
                        )
                        return Sent(
                            id=denied.id,
                            receipt=ProfileRefused(
                                **denied.receipt.model_dump(), detail=detail
                            ),
                        )
                task = Task(
                    id=operation,
                    correlation_id=request.correlation_id,
                    created=self._clock(),
                    budget=request.budget,
                    rules=request.conversation,
                    delegates=request.delegates,
                )

            if not self._route(task, subject, contract.name):
                return await self._refuse(
                    request, contract, Reason.PERMISSION, prior, started
                )
            result = task.reserve(request, contract, subject, intent, max_payload)
            if isinstance(result, Reason):
                return await self._refuse(
                    request, contract, result, prior or task, started
                )
            await self._save_proposal(task, prior)
            if not self._route(task, subject, contract.name) or not self._allows(
                contract.name, task.id, task
            ):
                await self._undo(task.id, prior)
                return await self._refuse(
                    request, contract, Reason.PERMISSION, prior, started
                )
            if not active() or task.expired(self._clock()):
                await self._undo(task.id, prior)
                if not active():
                    raise BridgeClosed("requester stopped")
                return await self._refuse(
                    request, contract, Reason.EXPIRED, prior, started
                )
            self._record(task, branch, contract, request, "reserved", started)
            return result

    def _record(
        self,
        task: Task | None,
        branch: UUID | None,
        contract: SpawnContract,
        request: Opening | Send,
        outcome: str,
        started: float,
        *,
        used: float | None = None,
        limit: float | None = None,
    ) -> None:
        current = task.branches[branch] if task and branch else None
        step = (
            task.sends.get(operation_key(contract.name, request.operation_id))
            if task
            else None
        )
        rules = task.rules if task else None
        if current:
            rules = current.rules
        if (
            task
            and isinstance(request, Send)
            and isinstance(request.action, Delegation)
        ):
            rules = task.delegates.get(contract.name)
        kind = rules.start if rules else None
        if isinstance(request, Send) and isinstance(request.action, str):
            kind = request.action
        previous = current.current if current else None
        if step and not isinstance(outcome, Reason):
            # Matching ingress can advance the branch before the publisher returns.
            previous = step.previous
        logger.info(
            "conversation decision",
            extra={
                "task_id": str(task.id) if task else None,
                "used": used,
                "limit": limit,
                "conversation_id": str(branch) if branch else None,
                "operation_id": str(request.operation_id),
                "envelope_id": str(step.message_id) if step else None,
                "rule": rules.name if rules else None,
                "previous": previous,
                "kind": kind,
                "outcome": outcome,
                "duration": perf_counter() - started,
            },
        )

    async def confirm(
        self,
        message: Envelope,
        request: Opening | Send,
        contract: SpawnContract,
        refused: bool,
    ) -> Outcome:
        started = perf_counter()
        index = request_id(request)
        async with self._lock:
            if message.task_id not in self._tasks:
                raise SendUnconfirmed(
                    BridgeClosed("task expired during publication"),
                    request.correlation_id,
                    message.operation_id,
                )
            task = self._tasks[message.task_id]
            step = task.sends[operation_key(contract.name, message.operation_id)]
            self._record(
                task,
                step.branch,
                contract,
                request,
                "storage_refused" if refused else "published",
                started,
            )
            if refused:
                step.storage_refused = True
            else:
                task.confirm(step)
            self._dirty.add(task.id)
            await self._save(task)
            if refused:
                return StorageRefused(
                    id=index, message_id=message.id, operation_id=message.operation_id
                )
            return Sent(
                id=index, receipt=task.receipt(request, contract, self._clock())
            )

    async def admit(
        self,
        item: Incoming,
        contract: SpawnContract,
        eligible: Callable[[], bool],
        *,
        wake: bool,
        prepare: bool = False,
        handoff: Handoff | None = None,
        report: Callable[[Notice], None] | None = None,
    ) -> Received | Reason | Duplicate | Preparation:
        """Commit before exposure and return the charge on proven cancellation."""
        started = perf_counter()
        async with self._lock:
            task = self._tasks.get(item.envelope.task_id)
            if task and not self._allows(contract.name, task.id, task):
                return Reason.PERMISSION
            if task and not task.expired(self._clock()):
                decision = await self._admit(
                    task, item, contract, eligible, prepare, handoff
                )
                if isinstance(decision, Preparation):
                    return decision
                task = self._tasks[task.id]
                reason, used, limit = self._admission_usage(task, decision)
            else:
                timing = (
                    task.timing
                    if task
                    else await finish(
                        partial(self._journal.expiry, item.envelope.task_id)
                    )
                )
                if timing:
                    decision = reason = Reason.EXPIRED
                    used, limit = self._elapsed(timing)
                else:
                    decision = Reason.UNKNOWN
                    reason = used = limit = None
            if isinstance(decision, Received):
                outcome = "admitted" if wake else "wait"
                conversation = str(decision.conversation_id)
            else:
                outcome = decision
                conversation = None
            logger.info(
                "delivery decision",
                extra={
                    "task_id": str(item.envelope.task_id),
                    "envelope_id": str(item.envelope.id),
                    "reason": reason,
                    "kind": item.envelope.kind,
                    "attempt": item.attempt,
                    "conversation_id": conversation,
                    "outcome": outcome,
                    "turns": len(task.deliveries) if task else None,
                    "used": used,
                    "limit": limit,
                    "duration": perf_counter() - started,
                },
            )
            if reason and report:
                notice = Notice(
                    NoticeKind.BUDGET_EXHAUSTED,
                    item.envelope.id,
                    reason=reason,
                    used=used,
                    limit=limit,
                    task_id=item.envelope.task_id,
                    conversation_id=item.envelope.conversation_id,
                    operation_id=item.envelope.operation_id,
                )
                authority = self.authorities.get(contract.name)
                # A terminal budget notice closes the manager job. Finish the admitted turn first.
                if authority and authority.connected and isinstance(decision, Received):
                    authority.after_wake = notice
                else:
                    report(notice)
            return decision

    def _elapsed(self, timing: tuple[float, float]) -> tuple[float, float]:
        created, timeout = timing
        return self._clock() - created, timeout

    def _admission_usage(
        self, task: Task, decision: Received | Reason | Duplicate
    ) -> tuple[Reason | None, float, float]:
        if decision == Reason.EXPIRED:
            return Reason.EXPIRED, *self._elapsed(task.timing)
        # A child result closes its branch but can spend the last shared turn.
        if (
            isinstance(decision, Received)
            and task.turns_exhausted
            and not any(
                delivery.branch == decision.conversation_id and delivery.hops == 0
                for delivery in task.deliveries.values()
            )
        ):
            return Reason.TURNS, *task.turn_usage
        if isinstance(decision, Received) and decision.status == Status.EXHAUSTED:
            branch = task.branches[decision.conversation_id]
            if not task.allows_depth(branch.hops + 1):
                return Reason.HOPS, *task.hop_usage(branch)
            if not task.turns_exhausted:
                return Reason.EXHAUSTED, *branch.exhausted_usage()
            decision = Reason.TURNS
        reason = Reason.TURNS if decision == Reason.TURNS else None
        return reason, *task.turn_usage

    async def _admit(
        self,
        prior: Task,
        item: Incoming,
        contract: SpawnContract,
        eligible: Callable[[], bool],
        prepare: bool,
        handoff: Handoff | None,
    ) -> Received | Reason | Duplicate | Preparation:
        # Matching ingress confirms the send even if we later withdraw the handoff.
        step = prior.publication(item)
        if step is None:
            return Reason.UNKNOWN
        if not step.published:
            prior.confirm(step)
            self._dirty.add(prior.id)
        refusal = prior.refusal(item, step, contract.name)
        profile = step.credential_profile
        if refusal is None and profile is not None:
            approved = (
                step.subject == contract.subject
                and self._profile_error(contract.name, profile) is None
            )
            if not approved or (
                not prepare
                and not (handoff and handoff.matches(profile, prior.id, contract.name))
            ):
                refusal = Reason.PERMISSION
        if prepare and refusal is None:
            # Keep matching ingress evidence even when provisioning later fails.
            if prior.id in self._dirty:
                await self._save(prior)
            return Preparation(prior.deadline - self._clock(), profile)
        task = prior.proposal()
        decision = refusal or task.admit(item, step, contract)
        if decision == Reason.TURNS:
            task.record_refusal(Reason.TURNS)
        await self._save_proposal(task, prior)
        if isinstance(decision, Received) and (
            not self._allows(contract.name, task.id, task)
            or not eligible()
            or task.expired(self._clock())
            or (handoff is not None and not handoff.start(decision))
        ):
            await self._undo(task.id, prior)
            if task.expired(self._clock()):
                return Reason.EXPIRED
            raise InterruptedError("handoff withdrawn")
        return decision

    def observe_wake(self, recipient: str, message: Received) -> None:
        if self._on_message:
            try:
                self._on_message(recipient, message)
            except Exception:  # noqa: BLE001 - an observer cannot stop delivery
                logger.warning("message observer failed")
        task = self._tasks[message.task_id]
        task.wakes += 1
        self._dirty.add(task.id)
        logger.info(
            "runtime wake",
            extra={
                "task_id": str(task.id),
                "conversation_id": str(message.conversation_id),
                "envelope_id": str(message.id),
                "attempt": message.delivery_attempt,
            },
        )

    async def close(self) -> None:
        async with self._lock:
            for task in self._tasks.values():
                self.summary(task)
                if task.id in self._dirty:
                    await self._persist(task)

    async def maintain(self) -> None:
        while True:
            await asyncio.sleep(PRUNE_INTERVAL)
            try:
                async with self._lock:
                    await self.prune()
            except JournalUnavailable:
                logger.warning("task expiry deferred while store unavailable")


@asynccontextmanager
async def open_tasks(
    store: Path | None = None,
    *,
    clock: Callable[[], float] = time,
    default_conversation: Conversation | None = None,
    budget: Budget | None = None,
    ceiling: Budget = DEFAULT_CEILING,
    on_message: MessageObserver | None = None,
) -> AsyncGenerator[Tasks]:
    async with open_journal(store) as journal:
        owner = Tasks(
            journal,
            clock,
            default_conversation or presets.collaboration(),
            budget or Budget(),
            ceiling,
            on_message,
        )
        await owner.restore()
        maintenance = asyncio.create_task(owner.maintain())
        try:
            yield owner
        finally:
            maintenance.cancel()
            await asyncio.gather(maintenance, return_exceptions=True)
            await owner.close()
