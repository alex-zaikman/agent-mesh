"""Authorize sends and handoffs against retained decisions."""

from __future__ import annotations

import logging
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from time import perf_counter, time
from typing import NoReturn
from uuid import UUID, uuid7

from tachles.bridge.errors import BridgeClosed, SendUnconfirmed
from tachles.bus.errors import BusError, StreamFull
from tachles.contract import presets
from tachles.contract.conversation import DEFAULT_CEILING, Budget, Kind, Terminal
from tachles.contract.envelope import MAX_ENVELOPE_BYTES, Envelope
from tachles.contract.protocol import (
    Reason,
    Received,
    Refused,
    Send,
    Sent,
    StorageRefused,
)
from tachles.contract.remote import Assignment
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import agent_recipient, matches
from tachles.contract.team import Action, ManagementResult
from tachles.contract.trace import new_trace_id
from tachles.sidecar.entries import (
    Admit,
    Finish,
    Published,
    Reserve,
    Retired,
    SendEntry,
    Start,
    Unsent,
)
from tachles.sidecar.history import Opened, rostered
from tachles.sidecar.notices import Notice, NoticeKind
from tachles.sidecar.outcomes import (
    Ended,
    Interrupted,
    Started,
    Unanswered,
    root_branch,
)
from tachles.sidecar.publication import PublicationScope
from tachles.sidecar.reservation import reserve_publication, send_intent, send_subject
from tachles.sidecar.retained import History, Unavailable, View
from tachles.sidecar.rights import Consumed
from tachles.sidecar.state import (
    Duplicate,
    Incoming,
    Opening,
    Publication,
    Reserved,
    Task,
    operation_id,
    operation_key,
)
from tachles.sidecar.task_events import TaskEvents
from tachles.sidecar.tasks import (
    Handoff,
    MessageObserver,
    Observations,
    Outcome,
    Preparation,
    request_id,
)
from tachles.sidecar.usage import BudgetUsage
from tachles.telemetry import context as ot

logger = logging.getLogger(__name__)


class Guard(Observations):
    def __init__(
        self,
        history: History,
        *,
        clock: Callable[[], float] = time,
        on_message: MessageObserver | None = None,
        roster: Mapping[str, UUID] | None = None,
    ) -> None:
        super().__init__(
            history.cached,
            history.tasks,
            clock,
            on_message,
            presets.request_reply(),
            Budget(),
            DEFAULT_CEILING,
        )
        self.owners: set[tuple[str, UUID]] = set()
        self.stopped: set[UUID] = set()
        self.history = history
        self.roster = roster
        self.waiters: set[tuple[UUID, str, UUID]] = set()
        self.paused = False
        self._unstarted: set[str] = set()
        self._events = TaskEvents(logger, clock)

    def observe_wake(self, recipient: str, message: Received) -> None:
        self.observe_delivery(recipient, message)

    @contextmanager
    def waiting(
        self, recipient: str, operation: UUID, task: UUID, *, owner: bool = False
    ) -> Generator[None]:
        """Register a trusted owner callback or an outstanding peer request."""
        key = (task, recipient, operation)
        if key in self.waiters:
            raise ValueError("already waiting")
        self.waiters.add(key)
        if owner:
            self.owners.add((recipient, task))
        try:
            yield
        finally:
            self.waiters.remove(key)
            self.owners.discard((recipient, task))

    async def reply_waiter(
        self, recipient: str, parent: UUID
    ) -> tuple[UUID, UUID] | None:
        """Return the task and operation of the send this reply answers."""
        await self.history.refresh()
        found = self.history.send(parent)
        if found is None:
            return None
        task_id, sender, step = found
        if step.sender != recipient:
            return None
        return task_id, operation_id(sender)

    async def resume(self) -> None:
        await self.history.refresh()
        self.paused = False

    def _member(self, task: Task, name: str | None) -> bool:
        if name is None:
            return not task.declared
        if task.declared:
            return bool(
                self.roster
                and name in task.bindings
                and self.roster.get(name) == task.bindings[name]
            )
        return self.roster is None

    def _live(self, task: Task, worker: str) -> bool:
        return (
            task.id not in self.stopped
            and self._member(task, worker)
            and not task.sealed
            and not task.expired(self.clock())
            and self._allows(task, worker)
        )

    def _pause(self, error: StreamFull) -> NoReturn:
        self.paused = True
        raise error

    def _allows(self, task: Task, worker: str) -> bool:
        authority = self.authorities.get(worker)
        if worker in self.remotes and (not authority or not authority.connected):
            return False
        if not authority:
            return task.declared or worker not in task.bindings
        return (
            authority.allows(task.id)
            and task.bindings.get(worker, authority.launch_id) == authority.launch_id
        )

    async def _claim(
        self,
        key: UUID,
        prior: View | None,
        change: Opened | SendEntry | Admit | Consumed | Reserve | Started,
    ) -> bool:
        if self.paused:
            raise Unavailable("task intake paused")
        try:
            return await self.history.submit(key, prior, change)
        except StreamFull as error:
            self._pause(error)

    async def _next(self, key: UUID, prior: View | None) -> View:
        current = await self.history.lookup(key)
        if not current or (prior and current.sequence <= prior.sequence):
            raise Unavailable("no fresh task revision")
        return current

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
        operation = request.operation_id
        name = contract.name
        intent = send_intent(request)
        sender = operation_key(name, operation)
        message_id = uuid7()
        start = None
        if isinstance(request, Opening):
            prior = await self.history.lookup(operation)
            start = Start(
                opening=ot.saved()
                if ot.current().is_valid
                and ot.current().trace_id == request.trace_id.int
                else ot.Parent.unrecorded(),
                budget=request.budget,
                rules=request.conversation,
                delegates=request.delegates,
            )
            task = (
                prior.task
                if prior
                else start.create(operation, request.trace_id, self.clock())
            )
        else:
            prior = await self.history.branch(request.conversation_id)
            task = prior.task

        def denied(reason: Reason) -> Sent:
            hidden = reason in (Reason.PERMISSION, Reason.UNKNOWN)
            used = limit = None
            actions = ()
            branch = request.conversation_id if isinstance(request, Send) else None
            if (
                isinstance(request, Send)
                and branch
                and task.branches.get(branch)
                and task.branches[branch].role(name)
                and reason != Reason.EXPIRED
            ):
                _, actions = task.snapshot(branch, contract, request.in_reply_to)
            if isinstance(request, Send) and not hidden:
                used, limit = BudgetUsage(self.clock).refusal(task, request, reason)
            self._events.conversation(
                task, branch, contract, request, reason, started, used=used, limit=limit
            )
            return Sent(
                id=request_id(request),
                receipt=Refused(
                    code=reason,
                    used=used,
                    limit=limit,
                    operation_id=operation,
                    trace_id=new_trace_id() if hidden else task.trace_id,
                    conversation_id=branch,
                    task_id=None if hidden else task.id,
                    actions=actions,
                ),
            )

        original = None
        while True:
            if not active():
                raise BridgeClosed("requester stopped")
            if not self._allows(task, name):
                return denied(Reason.PERMISSION)
            if isinstance(request, Opening) and (
                request.requester != name or request.credential_profile
            ):
                return denied(Reason.PERMISSION)
            subject = send_subject(request, contract, task)
            if isinstance(subject, Reason):
                return denied(subject)
            destination = agent_recipient(subject)
            if prior:
                if not self._member(task, name) or not self._member(task, destination):
                    return denied(Reason.PERMISSION)
            elif self.roster is not None and not rostered(self.roster, name, subject):
                return denied(Reason.PERMISSION)
            if task.expired(self.clock()):
                return denied(Reason.EXPIRED)
            existing = task.sends.get(sender)
            if existing:
                if existing.intent != intent or existing.subject != subject:
                    return denied(Reason.CONFLICT)
                if existing.message_id not in task.unsent:
                    return self._receipt(task, request, contract, existing)
            elif prior and isinstance(request, Opening):
                return denied(Reason.CONFLICT)
            if (
                isinstance(request, Send)
                and (delivery := task.parent(request, name))
                and (attempt is None or delivery.attempt != attempt)
            ):
                return denied(Reason.CONFLICT)
            if task.sealed:
                return denied(Reason.CLOSED)
            if task.id in self.stopped:
                return denied(Reason.PERMISSION)
            bound = task
            if not prior and self.roster is not None:
                bound = task.proposal()
                bound.declare(self.roster)
            binding = self._route(bound, subject, name)
            if binding is False:
                return denied(Reason.PERMISSION)
            if destination and (owner := self.authorities.get(destination)):
                if (
                    not owner.allows(task.id)
                    or not owner.launch_id
                    or not bound.accepts_binding(destination, owner.launch_id)
                ):
                    return denied(Reason.PERMISSION)
                binding = destination, owner.launch_id
            proposed = reserve_publication(
                task, request, contract, subject, intent, max_payload, message_id
            )
            if isinstance(proposed, Reason):
                return denied(proposed)
            result, step = proposed
            if original and original != result:
                return denied(Reason.CONFLICT)
            if publication:
                digest = (
                    publication.digest
                    if original
                    else publication.begin(task, request, result)
                )
                step = step.model_copy(update={"header_digest": digest})
            original = result
            send = SendEntry(
                operation=operation,
                step=step,
                binding=binding,
                start=start if not prior else None,
            )
            event = (
                Opened(
                    trace_id=task.trace_id,
                    created=task.created,
                    send=send,
                    roster=dict(self.roster) if self.roster is not None else None,
                )
                if not prior
                else send
            )
            if await self._claim(task.id, prior, event):
                break
            prior = await self._next(task.id, prior)
            task = prior.task
        current = (await self._next(task.id, prior)).task
        self._events.conversation(
            current,
            request.conversation_id if isinstance(request, Send) else None,
            contract,
            request,
            "reserved",
            started,
        )
        if (
            not active()
            or not self._live(current, name)
            or not self._member(current, destination)
            or (binding is not None and not self._live(current, binding[0]))
            or self._route(current, subject, name) is False
        ):
            await self._evidence(
                result.envelope, Unsent(key=sender, message=message_id)
            )
            if not active():
                raise BridgeClosed("requester stopped")
            return denied(
                Reason.EXPIRED if current.expired(self.clock()) else Reason.PERMISSION
            )
        return result

    def _receipt(
        self,
        task: Task,
        request: Opening | Send,
        contract: SpawnContract,
        step: Publication,
    ) -> Outcome:
        index = request_id(request)
        if step.storage_refused:
            return StorageRefused(
                id=index,
                trace_id=task.trace_id,
                operation_id=request.operation_id,
                message_id=step.message_id,
            )
        if step.published:
            return Sent(id=index, receipt=task.receipt(request, contract, self.clock()))
        raise SendUnconfirmed(
            BridgeClosed("confirmation pending"), task.trace_id, request.operation_id
        )

    async def _evidence(self, message: Envelope, event: Published | Unsent) -> Task:
        key = message.task_id
        try:
            async for view in self.history.revisions(key):
                task = view.task
                step = task.sends.get(event.key)
                if (
                    not step
                    or step.message_id != message.id
                    or task.trace_id != message.trace_id
                    or message.id in task.unsent
                ):
                    raise Unavailable("publication evidence does not match")
                if isinstance(event, Published) and (
                    step.storage_refused if event.refused else step.published
                ):
                    return task
                if await self.history.submit(key, view, event):
                    return (await self._next(key, view)).task
        except StreamFull as error:
            self._pause(error)
        raise Unavailable("no publication evidence")

    async def confirm(
        self,
        message: Envelope,
        request: Opening | Send,
        contract: SpawnContract,
        refused: bool,
    ) -> Outcome:
        key = operation_key(contract.name, request.operation_id)
        event = Published(key=key, message=message.id, refused=refused)
        task = await self._evidence(message, event)
        return self._receipt(task, request, contract, task.sends[key])

    def _waiting(
        self, task: Task, step: Publication, worker: str, waiting_for: UUID | None
    ) -> bool:
        if step.kind != Kind.RESULT or not step.branch or not step.parent:
            return False
        branch = task.branches[step.branch]
        return (
            branch.requester == worker
            and branch.latest == step.message_id
            and (
                step.parent == waiting_for
                or ((worker, task.id) in self.owners and root_branch(task, step.branch))
                or any(
                    (task.id, worker, operation_id(key)) in self.waiters
                    for key, request in task.sends.items()
                    if request.message_id == step.parent and request.sender == worker
                )
            )
        )

    def _open_return(self, task: Task, step: Publication) -> bool:
        """Allow one over-budget result for a parent that has no admitted result."""
        return (
            task.turns_exhausted
            and step.kind == Kind.RESULT
            and step.branch is not None
            and not any(
                prior.branch == step.branch
                and prior.parent == step.parent
                and prior.kind == Kind.RESULT
                and prior.message_id != step.message_id
                and prior.message_id not in task.unsent
                and any(
                    delivery.message_id == prior.message_id
                    for delivery in task.deliveries.values()
                )
                for prior in task.sends.values()
            )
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
        message = item.envelope
        key = message.task_id
        worker = contract.name
        branch = uuid7()
        if not any(
            matches(pattern, message.target) for pattern in contract.subscribe_subjects
        ):
            return Reason.PERMISSION
        view = await self._next(key, None)
        while True:
            task = view.task
            if task.expired(self.clock()):
                return Reason.EXPIRED
            if task.sealed:
                return Reason.CLOSED
            if not eligible():
                raise InterruptedError
            if not self._live(task, worker):
                return Reason.PERMISSION
            step = task.publication(item)
            if not step or step.message_id != message.id or message.id in task.unsent:
                raise Unavailable("send claim not observed")
            if not step.published:
                await self._evidence(
                    message,
                    Published(
                        key=operation_key(message.sender, message.operation_id),
                        message=message.id,
                        refused=False,
                    ),
                )
                view = await self._next(key, view)
                continue
            authority = self.authorities.get(worker)
            change = Admit.decide(
                task,
                item,
                step,
                worker,
                branch,
                authority.launch_id if authority else None,
            )
            if (change.delivery.branch, message.id) in task.unanswered:
                return Duplicate.COPY
            if change.key in task.active_turns:
                answer = task.response(change.delivery.branch, message.id, worker)
                if answer and answer.published:
                    return Duplicate.COPY
                raise Unavailable("prior turn unconfirmed")
            refusal = change.refusal(task, step)
            returning = self._open_return(task, step)
            over_budget_result = (
                task.turns_exhausted
                and step.kind == Kind.RESULT
                and step.branch is not None
            )
            retry = (
                refusal == Duplicate.COPY
                and not item.consumer
                and change.key in self._unstarted
            )
            if returning and (refusal is None or refusal == Reason.TURNS):
                if (wake and (worker, task.id) not in self.owners) or not self._waiting(
                    task, step, worker, item._waiting_for
                ):
                    raise InterruptedError("result requires a matching waiter")
            elif retry:
                received = task.received(item, contract, task.deliveries[change.key])
                if handoff and not handoff.start(received):
                    raise InterruptedError("admitted start failed")
                self._unstarted.discard(change.key)
                self._events.delivery(
                    task,
                    item,
                    received,
                    perf_counter(),
                    wake=wake,
                    reason=None,
                    used=None,
                    limit=None,
                )
                return received
            elif refusal:
                self._events.delivery(
                    task,
                    item,
                    refusal,
                    perf_counter(),
                    wake=wake,
                    reason=refusal if isinstance(refusal, Reason) else None,
                    used=None,
                    limit=None,
                )
                return refusal
            item._opening = task.opening
            item._header_digest = step.header_digest
            if prepare:
                return Preparation(
                    task.deadline - self.clock(), step.credential_profile
                )
            proposal = (
                Started(admission=change) if wake and item._reply_required else change
            )
            if await self._claim(key, view, proposal):
                break
            view = await self._next(key, view)
        current = (await self._next(key, view)).task
        if (
            (
                over_budget_result
                and (
                    not self._open_return(current, step)
                    or not self._waiting(
                        current, step, worker, item._waiting_for
                    )
                )
            )
            or not eligible()
            or not self._live(current, worker)
            or current.deliveries[change.key] != change.delivery
        ):
            if change.key in current.deliveries:
                self._unstarted.add(change.key)
            raise InterruptedError
        received = current.received(item, contract, change.delivery)
        if handoff and not handoff.start(received):
            self._unstarted.add(change.key)
            raise InterruptedError("admitted start failed")
        self._unstarted.discard(change.key)
        self._events.delivery(
            current,
            item,
            received,
            perf_counter(),
            wake=wake,
            reason=None,
            used=None,
            limit=None,
        )
        if report and current.turns_exhausted and change.key not in task.deliveries:
            used, limit = current.turn_usage
            notice = Notice(
                NoticeKind.BUDGET_EXHAUSTED,
                message.id,
                reason=Reason.TURNS,
                used=used,
                limit=limit,
                task_id=key,
                conversation_id=received.conversation_id,
                operation_id=message.operation_id,
            )
            authority = self.authorities.get(worker)
            if wake and authority:
                authority.after_wake = notice
            else:
                report(notice)
        return received

    async def consume(self, right: Consumed, active: Callable[[], bool]) -> bool:
        key = right.assignment.task
        try:
            async for prior in self.history.revisions(key):
                task = prior.task
                if (
                    not active()
                    or not self._live(task, right.member)
                    or right.key in task.consumed
                    or not right.current(task)
                ):
                    return False
                if await self._claim(key, prior, right):
                    current = (await self._next(key, prior)).task
                    return (
                        active()
                        and self._live(current, right.member)
                        and right.current(current)
                    )
        except StreamFull:
            raise
        except BusError, Unavailable:
            logger.warning("right consumption unavailable during task recovery")
            return False
        return False

    def live_remote(self, name: str, wake: Received, *, consent: bool = False) -> bool:
        task = self.history.cached(wake.task_id)
        if not task or not self._live(task, name) or name not in task.bindings:
            return False
        right = Consumed(
            member=name, assignment=Assignment.for_wake(task.bindings[name], wake)
        )
        branch = task.branches.get(wake.conversation_id)
        if not branch or branch.requester != wake.sender:
            return False
        # A final reply closes the branch before its receipt reaches the proxy.
        return right.current(task, consent=True) if consent else right.assigned(task)

    async def confirm_remote(self, name: str, wake: Received) -> bool:
        try:
            await self.history.refresh(wake.task_id)
        except BusError, Unavailable:
            logger.warning("remote approval unavailable during task recovery")
            return False
        return self.live_remote(name, wake, consent=True)

    async def mutation(
        self,
        key: UUID,
        decide: Callable[[Task], Reserve | Finish | ManagementResult | None],
        *,
        publish: Callable[[], None] | None = None,
    ) -> ManagementResult | None:
        async for view in self.history.revisions(key):
            task = view.task
            if task.expired(self.clock()):
                raise ValueError("task expired")
            event = decide(task)
            if event is None or isinstance(event, ManagementResult):
                return event
            if isinstance(event, Reserve):
                if event.record.action != Action.STOP and (
                    task.id in self.stopped
                    or task.turns_exhausted
                    or task.sealed
                    or task.declared
                ):
                    raise ValueError("creation unavailable")
                if not await self._claim(key, view, event):
                    continue
                return None
            prior = task.mutations[event.key]
            if prior.outcome:
                if prior.outcome != event.outcome:
                    raise ValueError("management outcome conflict")
                return prior.outcome
            if not await self.history.submit(key, view, event):
                continue
            if publish:
                fresh = (await self._next(key, view)).task
                if fresh.expired(self.clock()) or fresh.sealed:
                    raise Unavailable("launch no longer active")
                publish()
            return event.outcome
        raise Unavailable("management unavailable")

    async def retired(self, key: UUID, fact: Retired, *, defer: bool) -> None:
        async for view in self.history.revisions(key):
            if await self.history.submit(key, view, fact):
                return

    async def finish(
        self, key: UUID, outcome: Terminal, result: UUID | None = None
    ) -> bool:
        """Only the winning writer may report a terminal decision."""
        if outcome == Terminal.CANCELLED:
            self.stopped.add(key)
        async for view in self.history.revisions(key):
            end = Ended(outcome=outcome, observed=self.clock(), result=result)
            if not end.applies(view.task):
                return False
            if await self.history.submit(key, view, end):
                return True
        return False

    async def seal(self, key: UUID) -> None:
        await self.finish(key, Terminal.CANCELLED)

    async def interrupt(self, recipient: str, wake: Received) -> None:
        async for view in self.history.revisions(wake.task_id):
            task = view.task
            for key in task.active_turns:
                d = task.deliveries[key]
                if (d.branch, d.message_id, d.attempt, d.worker) == (
                    wake.conversation_id,
                    wake.id,
                    wake.delivery_attempt,
                    recipient,
                ):
                    if task.response(d.branch, d.message_id, recipient):
                        return
                    if await self.history.submit(
                        task.id, view, Interrupted(key=key, attempt=d.attempt)
                    ):
                        return
                    break
            else:
                return

    async def unanswered(
        self, recipient: str, wake: Received, *, failed: bool = False
    ) -> bool:
        """Return true only when a reply is ruled out and the evidence is retained."""
        fact = Unanswered(
            failed=failed,
            branch=wake.conversation_id,
            message=wake.id,
            recipient=recipient,
            attempt=wake.delivery_attempt,
        )
        async for view in self.history.revisions(wake.task_id):
            if (wake.conversation_id, wake.id) in view.task.unanswered:
                return True
            if view.task.expired(self.clock()):
                raise Unavailable("turn expired before settlement")
            if not fact.applies(view.task):
                if view.task.branches[wake.conversation_id].pending:
                    raise Unavailable("reply pending")
                return False
            if await self.history.submit(wake.task_id, view, fact):
                return True
        raise Unavailable("turn outcome unconfirmed")
