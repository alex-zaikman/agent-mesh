"""Serialize trusted task decisions without holding a transaction across I/O."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    Generator,
    Iterable,
    Mapping,
)
from contextlib import asynccontextmanager, contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter, time
from typing import Literal
from uuid import UUID, uuid7

from opentelemetry import trace
from pydantic import BaseModel

from tachles.bridge.errors import BridgeClosed, RemoteFailure, SendUnconfirmed
from tachles.contract import presets
from tachles.contract.conversation import (
    DEFAULT_CEILING,
    Budget,
    Conversation,
)
from tachles.contract.envelope import MAX_ENVELOPE_BYTES, Envelope, payload_text
from tachles.contract.protocol import (
    STORAGE_REFUSED,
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
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import agent_subject, target_subject
from tachles.contract.team import ManagementResult
from tachles.credentials.grants import Grant
from tachles.database.tasks import Journal, JournalUnavailable, open_journal
from tachles.logs.context import without_request_context
from tachles.sidecar.entries import (
    Admit,
    Finish,
    Published,
    Reserve,
    Retired,
    Seal,
    SendEntry,
    Start,
)
from tachles.sidecar.ledger import Ledger, drain
from tachles.sidecar.management import Authority
from tachles.sidecar.notices import NO_REPLY, Notice, NoticeKind
from tachles.sidecar.publication import PublicationScope, refusal
from tachles.sidecar.reservation import reserve_publication, send_intent, send_subject
from tachles.sidecar.state import (
    Duplicate,
    Incoming,
    Opening,
    Reserved,
    Task,
    operation_key,
)
from tachles.sidecar.task_events import TaskEvents
from tachles.sidecar.tracing import task_scope
from tachles.sidecar.usage import BudgetUsage
from tachles.telemetry import context as ot
from tachles.telemetry import names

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


def _pending(request: Opening | Send, task: Task) -> SendUnconfirmed:
    return SendUnconfirmed(
        BridgeClosed("confirmation pending"),
        task.trace_id,
        request.operation_id,
    )


def _conversation_id(request: Opening | Send) -> UUID | None:
    return request.conversation_id if isinstance(request, Send) else None


class _Withdraw(Exception):
    """A committed proposal lost its authority before handoff."""


type MessageObserver = Callable[[str, Received], None]


class Observations:
    def __init__(
        self,
        view: Callable[[UUID], Task | None],
        all_tasks: Callable[[], Iterable[Task]],
        clock: Callable[[], float],
        on_message: MessageObserver | None,
        default: Conversation,
        budget: Budget,
        ceiling: Budget,
    ) -> None:
        self._default = default
        self._budget = Budget().resolve(budget, ceiling)
        self._ceiling = ceiling
        self._publishers: dict[str, tuple[Publisher, frozenset[str]]] = {}

        self.remotes: dict[str, tuple[str, str, str, str]] = {}
        self.authorities: dict[str, Authority] = {}
        self._view = view
        self._all_tasks = all_tasks
        self.clock = clock
        self._on_message = on_message
        self._waiters: dict[str, Callable[[], None]] = {}
        self._unanswered: dict[UUID, set[UUID]] = {}

    def opening_context(self, wake: Received) -> trace.SpanContext:
        task = self._view(wake.task_id)
        if task and task.trace_id == wake.trace_id:
            return task.opening.restore(task.trace_id)
        return ot.Parent.unrecorded().restore(wake.trace_id)

    def remaining(self, key: UUID) -> float:
        task = self._view(key)
        return max(0, task.deadline - self.clock()) if task else 0

    def unfinished(self, requester: str) -> bool:
        """Detect surviving, unsealed openings before a new host takes over."""
        return any(
            not task.sealed
            and not task.expired(self.clock())
            and operation_key(requester, task.id) in task.sends
            for task in self._all_tasks()
        )

    def approval_window(self, key: UUID) -> float:
        task = self._view(key)
        return task.approval_remaining(self.clock()) if task else 0

    def bound(self, key: UUID, name: str, launch: UUID) -> bool:
        task = self._view(key)
        return bool(task and task.bindings.get(name) == launch)

    def _route(
        self, task: Task, subject: str, sender: str
    ) -> tuple[str, UUID] | Literal[False] | None:
        destination = next(
            (name for name in self.remotes if agent_subject(name) == subject), None
        )
        if not destination:
            return None
        auth = self.authorities.get(destination)
        if (
            not auth
            or not auth.launch_id
            or not auth.connected
            or not auth.allows(task.id)
            or self.remotes[destination][0] != sender
            or not task.accepts_binding(destination, auth.launch_id)
        ):
            return False
        if destination in task.bindings:
            return None
        return destination, auth.launch_id

    def observe_delivery(self, recipient: str, message: Received) -> None:
        """Notify the host observer of a claimed delivery without counting a wake."""
        if self._on_message:
            try:
                self._on_message(recipient, message)
            except Exception:  # noqa: BLE001 - an observer cannot stop delivery
                logger.warning("message observer failed")

    def answered(self, recipient: str, message: Received) -> bool:
        """Tell whether `recipient` replied to `message`. Delegating is not a reply."""
        task = self._view(message.task_id)
        return (
            task is None
            or task.response(message.conversation_id, message.id, recipient) is not None
        )

    def abandon(self, message: Received) -> None:
        """Record that `message` gets no reply, and let its sender stop waiting."""
        task = self._view(message.task_id)
        if task is None:
            return
        if not task.allow_returns:
            task._unanswered.add(message.id)
        if recheck_waits := self._waiters.get(message.sender):
            recheck_waits()

    def abandoned(self, task: UUID, message: UUID) -> str | None:
        found = self._view(task)
        if not found:
            return None
        if message in found._unanswered:
            return NO_REPLY
        return next(
            (
                reason
                for (_, parent), reason in found.unanswered.items()
                if parent == message
            ),
            None,
        )

    @property
    def budget(self) -> Budget:
        """Return the mesh budget new tasks inherit."""
        return self._budget

    @contextmanager
    def register(
        self,
        name: str,
        publish: Publisher,
        profiles: frozenset[str] = frozenset(),
        recheck_waits: Callable[[], None] | None = None,
    ) -> Generator[None]:
        if name in self._publishers:
            raise ValueError("duplicate live requester")
        self._publishers[name] = publish, profiles
        if recheck_waits:
            self._waiters[name] = recheck_waits
        try:
            yield
        finally:
            del self._publishers[name]
            self._waiters.pop(name, None)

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
        with ot.operation(names.TASK_START):
            request = Opening(
                requester=requester,
                target=target,
                payload=payload_text(payload),
                conversation=conversation or self._default,
                budget=self._budget.resolve(budget, self._ceiling),
                delegates={} if delegates is None else delegates,
                credential_profile=credential_profile,
                operation_id=operation_id or uuid7(),
            )
            result = await self._publishers[requester][0](request)
            if isinstance(result, Failure):
                raise RemoteFailure(
                    result.code,
                    result.detail,
                    request.trace_id,
                    operation_id=request.operation_id,
                )
            if isinstance(result, StorageRefused):
                raise RemoteFailure(
                    FailureCode.STORAGE_REFUSED,
                    STORAGE_REFUSED,
                    result.trace_id,
                    message_id=result.message_id,
                    operation_id=request.operation_id,
                )
            return result.receipt


class Tasks(Observations):
    def __init__(
        self,
        journal: Journal,
        clock: Callable[[], float],
        default: Conversation,
        budget: Budget,
        ceiling: Budget,
        on_message: MessageObserver | None = None,
    ) -> None:
        self._journal = journal
        self._events = TaskEvents(logger, clock)
        self._usage = BudgetUsage(clock)
        self._ledger = Ledger(journal, self._events)
        self._tasks = self._ledger.tasks
        super().__init__(
            self._tasks.get,
            self._tasks.values,
            clock,
            on_message,
            default,
            budget,
            ceiling,
        )
        self._lock = asyncio.Lock()

    async def seal(self, key: UUID) -> None:
        async with self._lock:
            task = self._tasks.get(key)
            if task and not task.expired(self.clock()):
                if not task.sealed:
                    self._ledger.observe(task, Seal())
                await self._flush(key)

    async def _flush(self, key: UUID) -> None:
        async def save() -> None:
            if task := self._tasks.get(key):
                await self._ledger.save(task)

        await self._ledger.decide(key, save)

    async def retired(self, key: UUID, fact: Retired, *, defer: bool) -> None:
        async with self._lock:
            if task := self._tasks.get(key):
                self._ledger.observe(task, fact)
                if not defer:
                    await self._flush(key)

    async def mutation(
        self,
        key: UUID,
        decide: Callable[[Task], Reserve | Finish | ManagementResult | None],
        *,
        publish: Callable[[], None] | None = None,
    ) -> ManagementResult | None:
        """Only a typed decision changes authority. Promotion is never retried."""

        async def attempt() -> ManagementResult | None:
            prior = self._tasks.get(key)
            if prior is None or prior.expired(self.clock()):
                raise ValueError("task expired")
            entry = decide(prior)
            if entry is None or isinstance(entry, ManagementResult):
                return entry
            task = prior.proposal()
            entry.apply(task)

            def expose() -> None:
                if task.expired(self.clock()):
                    raise ValueError("task expired")
                if publish:
                    publish()

            await self._ledger.save(task, entry, expose)
            return entry.outcome if isinstance(entry, Finish) else None

        async with self._lock:
            return await self._ledger.decide(key, attempt)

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
            try:
                await self._ledger.resolve(wake.task_id)
            except JournalUnavailable:
                logger.warning("remote approval unavailable during task recovery")
                return False
            return self.live_remote(name, wake, consent=True)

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

    async def restore(self) -> None:
        await self._ledger.restore()
        await self.prune()

    async def prune(self) -> None:
        await self._ledger.maintain(self.clock())

    async def _replay(
        self, task: Task, request: Opening | Send, contract: SpawnContract, intent: str
    ) -> Outcome | Reason | None:
        existing = task.sends.get(operation_key(contract.name, request.operation_id))
        if not existing:
            return Reason.CONFLICT if isinstance(request, Opening) else None
        if existing.intent != intent:
            return Reason.CONFLICT
        if task.id in self._ledger.dirty:
            # A prior confirmation may have reached memory while the store was down.
            try:
                await self._ledger.save(task)
            except JournalUnavailable as error:
                raise _pending(request, task) from error
        index = request_id(request)
        if existing.storage_refused:
            return StorageRefused(
                id=index,
                trace_id=task.trace_id,
                operation_id=request.operation_id,
                message_id=existing.message_id,
            )
        if existing.published:
            return Sent(id=index, receipt=task.receipt(request, contract, self.clock()))
        raise _pending(request, task)

    async def _refuse(
        self,
        request: Opening | Send,
        contract: SpawnContract,
        code: Reason,
        task: Task | None,
        started: float,
        publication: PublicationScope | None = None,
    ) -> Sent:
        target = send_subject(request, contract, task)
        if isinstance(request, Opening):
            target = target_subject(request.target)
            parent = ot.current()
        elif (
            task is not None
            and task.parent(request, contract.name) is not None
            and self._allows(contract.name, task.id, task)
        ):
            parent = task.opening.restore(task.trace_id)
        else:
            parent = None
        if task and task.id in self._tasks:
            proposal = task.model_copy(update={"refusals": task.refusals.copy()})
            proposal.record_refusal(code)
            try:
                await self._ledger.save(proposal)
            except JournalUnavailable, asyncio.CancelledError:
                # The ledger may have installed the count before propagating cancellation.
                if task.refusals != proposal.refusals:
                    task.refusals = proposal.refusals
                    self._ledger.dirty.add(task.id)
                raise
        with refusal(
            contract.name,
            names.SUBJECT if isinstance(target, Reason) else target,
            code,
            parent=parent,
            publication=publication,
        ):
            return self._record_refusal(request, contract, code, task, started)

    def _record_refusal(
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
        if (
            task
            and isinstance(request, Send)
            and branch
            and task.branches[branch].role(contract.name)
        ):
            task_id = task.id
            if code != Reason.EXPIRED:
                _, actions = task.snapshot(branch, contract, request.in_reply_to)
            used, limit = self._usage.refusal(task, request, code)
        self._events.conversation(
            task, branch, contract, request, code, started, used=used, limit=limit
        )
        return Sent(
            id=request_id(request),
            receipt=Refused(
                code=code,
                operation_id=request.operation_id,
                trace_id=ot.trace_id(),
                conversation_id=branch,
                task_id=task_id,
                actions=actions,
                used=used,
                limit=limit,
            ),
        )

    async def _new_task(
        self, request: Opening, contract: SpawnContract, started: float
    ) -> Task | Sent:
        operation = request.operation_id
        if await self._ledger.expiry(operation):
            return await self._refuse(request, contract, Reason.EXPIRED, None, started)
        if request.credential_profile is not None:
            detail = self._profile_error(request.target, request.credential_profile)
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
        return Task(
            opening=ot.saved()
            if ot.current().is_valid and ot.current().trace_id == request.trace_id.int
            else ot.Parent.unrecorded(),
            id=operation,
            trace_id=request.trace_id,
            created=self.clock(),
            budget=request.budget,
            rules=request.conversation,
            delegates=request.delegates,
        )

    async def _proposal(
        self,
        prior: Task | None,
        request: Opening | Send,
        contract: SpawnContract,
        intent: str,
        started: float,
    ) -> Task | Outcome | Reason:
        if prior is None:
            if isinstance(request, Opening):
                return await self._new_task(request, contract, started)
            return Reason.UNKNOWN
        if prior.expired(self.clock()):
            return Reason.EXPIRED
        with task_scope(prior):
            replay = await self._replay(prior, request, contract, intent)
            if replay is not None and not isinstance(replay, Reason):
                self._events.conversation(
                    prior,
                    _conversation_id(request),
                    contract,
                    request,
                    "replay",
                    started,
                )
        return replay if replay is not None else prior.proposal()

    async def reserve(
        self,
        request: Opening | Send,
        contract: SpawnContract,
        active: Callable[[], bool],
        max_payload: int = MAX_ENVELOPE_BYTES,
        publication: PublicationScope | None = None,
        attempt: int | None = None,
    ) -> Reserved | Outcome:
        started = perf_counter()
        branch = _conversation_id(request)
        operation = request.operation_id
        intent = send_intent(request)
        message_id = uuid7()
        original: list[Reserved] = []

        def task_key() -> UUID | None:
            return self._ledger.branches.get(branch) if branch else operation

        async def refuse(code: Reason, task: Task | None) -> Sent:
            return await self._refuse(
                request,
                contract,
                code,
                task,
                started,
                publication if original else None,
            )

        async def attempt() -> Reserved | Outcome:
            key = task_key()
            prior = self._tasks.get(key) if key else None
            if not active():
                raise BridgeClosed("requester stopped")
            if key and not self._allows(contract.name, key, prior):
                return await refuse(Reason.PERMISSION, prior)
            subject = send_subject(request, contract, prior)
            if isinstance(subject, Reason):
                return await refuse(subject, prior)
            task = await self._proposal(prior, request, contract, intent, started)
            if isinstance(task, Reason):
                return await refuse(task, prior)
            if not isinstance(task, Task):
                return task
            binding = self._route(task, subject, contract.name)
            if binding is False:
                return await refuse(Reason.PERMISSION, prior)
            proposed = reserve_publication(
                task, request, contract, subject, intent, max_payload, message_id
            )
            if isinstance(proposed, Reason):
                return await refuse(proposed, prior or task)
            result, step = proposed
            if original and original[0] != result:
                return await refuse(Reason.CONFLICT, prior)
            if publication:
                digest = (
                    publication.begin(task, request, result)
                    if not original
                    else publication.digest
                )
                step = step.model_copy(update={"header_digest": digest})
            if not original:
                original.append(result)
            start = (
                Start(
                    opening=task.opening,
                    rules=task.rules,
                    budget=task.budget,
                    delegates=task.delegates,
                )
                if prior is None
                else None
            )
            change = SendEntry(
                operation=operation, step=step, binding=binding, start=start
            )
            change.apply(task)

            def check() -> None:
                if self._route(
                    task, subject, contract.name
                ) is not None or not self._allows(contract.name, task.id, task):
                    raise _Withdraw(Reason.PERMISSION)
                if not active():
                    raise BridgeClosed("requester stopped")
                if task.expired(self.clock()):
                    raise _Withdraw(Reason.EXPIRED)

            try:
                await self._ledger.save(task, change, check)
            except _Withdraw as error:
                return await refuse(error.args[0], prior)
            self._events.conversation(
                task, branch, contract, request, "reserved", started
            )
            return result

        async with self._lock:
            key = task_key()
            try:
                return await self._ledger.decide(key, attempt)
            except JournalUnavailable as error:
                task = self._tasks.get(key) if key else None
                send = operation_key(contract.name, operation)
                if task and self._ledger.pending_publication(task.id, send):
                    step = task.sends[send]
                    if step.intent == intent:
                        raise _pending(request, task) from error
                raise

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
            key = operation_key(contract.name, message.operation_id)
            task = self._tasks.get(message.task_id)
            step = task.sends.get(key) if task else None
            if (
                task is None
                or not step
                or step.message_id != message.id
                or task.trace_id != message.trace_id
            ):
                raise SendUnconfirmed(
                    BridgeClosed("task expired during publication"),
                    message.trace_id,
                    message.operation_id,
                )
            if not (step.storage_refused if refused else step.published):
                self._ledger.observe(
                    task, Published(key=key, message=message.id, refused=refused)
                )
            self._events.conversation(
                task,
                step.branch,
                contract,
                request,
                "storage_refused" if refused else "published",
                started,
            )
            await self._flush(task.id)
            if message.task_id not in self._tasks:
                raise _pending(request, task)
            task = self._tasks[message.task_id]
            if refused:
                return StorageRefused(
                    id=index,
                    trace_id=message.trace_id,
                    message_id=message.id,
                    operation_id=message.operation_id,
                )
            return Sent(id=index, receipt=task.receipt(request, contract, self.clock()))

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
        branch = uuid7()

        async def attempt() -> Received | Reason | Duplicate | Preparation:
            task = self._tasks.get(item.envelope.task_id)
            if task and not self._allows(contract.name, task.id, task):
                return Reason.PERMISSION
            if task and not task.expired(self.clock()):
                decision = await self._admit(
                    task, item, contract, eligible, prepare, handoff, branch
                )
                if isinstance(decision, Preparation):
                    return decision
                task = self._tasks[task.id]
                reason, used, limit = self._usage.admission(task, decision)
            else:
                timing = (
                    task.timing
                    if task
                    else await self._ledger.expiry(item.envelope.task_id)
                )
                if timing:
                    decision = reason = Reason.EXPIRED
                    used, limit = self._usage.elapsed(timing)
                else:
                    decision = Reason.UNKNOWN
                    reason = used = limit = None
            self._events.delivery(
                task,
                item,
                decision,
                started,
                wake=wake,
                reason=reason,
                used=used,
                limit=limit,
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

        async with self._lock:
            key = item.envelope.task_id
            task = self._tasks.get(key)
            if (
                task
                and not task.expired(self.clock())
                and self._allows(contract.name, key, task)
            ):
                step = task.publication(item)
                if step and not step.published:
                    message = item.envelope
                    self._ledger.observe(
                        task,
                        Published(
                            key=operation_key(message.sender, message.operation_id),
                            message=message.id,
                            refused=False,
                        ),
                    )
            return await self._ledger.decide(key, attempt)

    async def _admit(
        self,
        prior: Task,
        item: Incoming,
        contract: SpawnContract,
        eligible: Callable[[], bool],
        prepare: bool,
        handoff: Handoff | None,
        branch: UUID,
    ) -> Received | Reason | Duplicate | Preparation:
        # Matching ingress confirms the send even if we later withdraw the handoff.
        step = prior.publication(item)
        if step is None:
            return Reason.UNKNOWN
        change = Admit.decide(prior, item, step, contract.name, branch)
        refusal = change.refusal(prior, step)
        item._opening = prior.opening
        item._header_digest = step.header_digest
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
            if prior.id in self._ledger.dirty:
                await self._ledger.save(prior)
            return Preparation(prior.deadline - self.clock(), profile)
        with (
            ot.resume(prior.opening.restore(prior.trace_id))
            if ot.current().trace_id != prior.trace_id.int
            else nullcontext()
        ):
            task = prior.proposal()
            if refusal:
                if refusal == Reason.TURNS:
                    task.record_refusal(Reason.TURNS)
                await self._ledger.save(task)
                return refusal
            change.apply(task)
            decision = task.received(item, contract, change.delivery)

            def expose() -> None:
                if (
                    not self._allows(contract.name, task.id, task)
                    or not eligible()
                    or task.expired(self.clock())
                    or (handoff is not None and not handoff.start(decision))
                ):
                    raise _Withdraw

            try:
                await self._ledger.save(task, change, expose)
            except _Withdraw:
                if task.expired(self.clock()):
                    return Reason.EXPIRED
                raise InterruptedError("handoff withdrawn") from None
            return decision

    def observe_wake(self, recipient: str, message: Received) -> None:
        self.observe_delivery(recipient, message)
        task = self._tasks[message.task_id]
        task.wakes += 1
        self._ledger.dirty.add(task.id)
        self._events.wake(message)

    async def close(self, maintenance: asyncio.Task[None]) -> None:
        maintenance.cancel()
        await asyncio.gather(maintenance, return_exceptions=True)
        async with self._lock:
            await self._ledger.maintain(self.clock(), close=True)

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
        maintenance = asyncio.create_task(
            owner.maintain(), context=without_request_context()
        )
        try:
            yield owner
        finally:
            await drain(owner.close(maintenance))
