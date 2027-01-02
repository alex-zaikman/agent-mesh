"""Run a private owner conversation through a fixed, task-delegating manager."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Mapping
from contextlib import ExitStack, asynccontextmanager
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid5

from tachles.bridge.client import BridgeClient, connect
from tachles.bridge.errors import BridgeError
from tachles.contract.conversation import (
    Actions,
    Budget,
    Conversation,
    CustomKind,
    Kind,
    Role,
    Status,
    Terminal,
)
from tachles.contract.presets import collaboration
from tachles.contract.protocol import Reason, Refused, SendReceipt
from tachles.contract.spawn import SpawnContract
from tachles.contract.team import Action
from tachles.contract.trace import DeliveryContext
from tachles.logs.context import bind_trace, current_delivery, current_trace_id
from tachles.runtimes.lifecycle import Lifecycle
from tachles.sidecar.generation import StartedRuntime
from tachles.sidecar.guard import Guard
from tachles.sidecar.notices import NoticeKind
from tachles.spawner.agent import Agent, AgentNotice
from tachles.spawner.approvals import Approvals
from tachles.spawner.harness import HarnessConfig
from tachles.spawner.mesh import Mesh
from tachles.spawner.policy import HarnessProfile, ManagementPolicy
from tachles.spawner.team import Team
from tachles.steering.chat import (
    Chat,
    Decision,
    Post,
    Question,
    Reply,
    Request,
    Update,
    now,
)

logger = logging.getLogger(__name__)
STEER = CustomKind("steer")
MANAGER = "manager"
OWNER = "owner"
FRESHNESS = 300
MAX_EVENTS = 4096
MAX_EARLY = 8
INTAKE_LIMIT = 64
REMOTE_UNCONFIRMED = "Remote work unconfirmed. Check outstanding work."


def owner_conversation() -> Conversation:
    base = collaboration()
    work = {**base.rules[Kind.UPDATE], Role.REQUESTER: (STEER,)}
    return Conversation(
        name="owner",
        start=base.start,
        limits=base.limits,
        end=base.end,
        rules={
            Kind.REQUEST: {Role.RESPONDER: (Kind.UPDATE,)},
            Kind.UPDATE: work,
            Kind.ANSWER: work,
            STEER: work,
            Kind.QUESTION: base.rules[Kind.QUESTION],
        },
    )


def operation(event: Request) -> UUID:
    return uuid5(NAMESPACE_URL, f"tachles/{event.actor}/{event.event}")


@dataclass(frozen=True)
class Delivery:
    context: DeliveryContext
    trace: UUID | None
    text: str


@dataclass
class Job:
    root: Request
    opening: SendReceipt
    parent: Delivery | None = None
    actions: Actions = ()
    cutoff: Decimal = Decimal(0)
    early: list[Reply] = field(default_factory=list)


@dataclass(frozen=True)
class Notice:
    thread: str
    text: str


@dataclass(frozen=True)
class Retired:
    launch: UUID


class Manager:
    """Own the requester and manager. Register existing teammates on team before run."""

    def __init__(
        self,
        mesh: Mesh,
        chat: Chat,
        owner: str,
        config: HarnessConfig,
        *,
        profiles: Mapping[str, HarnessProfile],
        workers: frozenset[str],
        peers: frozenset[str] = frozenset(),
        harness: str = "codex",
        budget: Budget | None = None,
    ) -> None:
        if (
            not owner.strip()
            or not profiles
            or not workers
            or workers & peers
            or {OWNER, MANAGER} & (workers | peers)
        ):
            raise ValueError(
                "configure a private owner, distinct routes and worker profiles"
            )
        self.mesh, self.chat, self.owner = mesh, chat, owner
        self.guard = mesh._tasks if isinstance(mesh._tasks, Guard) else None
        self.approvals = Approvals(
            chat, owner, mesh._tasks.approval_window, guard=self.guard
        )
        self.team = Team(
            mesh,
            profiles=profiles,
            capacity=1 + len(peers) + len(workers),
            approvals=self.approvals,
            on_notice=self._notice,
        )
        self.policy = ManagementPolicy(
            actions=frozenset({Action.SPAWN, Action.LIST}),
            profiles=frozenset(profiles),
            worker_names=workers,
            max_children=len(workers),
            max_creations=len(workers),
        )
        self.routes = SpawnContract(MANAGER, [OWNER, *sorted(peers | workers)])
        self.peers = peers
        self.config = replace(
            config,
            role=f"""You manage agents on behalf of {owner}. The requester is {OWNER}.
First send an update before delegating. Clarify the assignment, discover teammates and delegate.
End your turn after delegating or asking a question. Never sleep or poll for replies.
The mesh delivers queued messages only after your turn ends. Resume work on the next delivery.
Existing teammates: {sorted(peers)}. You may spawn up to {self.policy.max_children} task workers using names {sorted(workers)} and profiles {sorted(self.policy.profiles)}.
Use send_message under this task. Retain the latest owner and worker message IDs and conversation IDs separately. Ask the owner questions, then answer the worker on its own branch.
Apply {STEER} and answers to unfinished work. Explain what changed and what already ran.
Request consent through request_approval. Never approve on behalf of the owner or bypass denial.
Check the team's work and return a result or blockers to the owner.
{config.role}""",
        )
        self.harness, self.budget = harness, budget
        self.agent: Agent | None = None
        self.requester: Agent | None = None
        self.client: BridgeClient
        self.job: Job | None = None
        self.waits = ExitStack()
        self.busy: str | None = None
        self.events: asyncio.Queue[
            Request | Delivery | AgentNotice | Notice | Retired | None
        ] = asyncio.Queue(2 * INTAKE_LIMIT)
        self.seen: dict[str, Decimal] = {}

    @asynccontextmanager
    async def _inbox(self, socket: Path) -> AsyncGenerator[StartedRuntime]:
        async def capture(text: str) -> None:
            context = current_delivery()
            if context and context.sender == MANAGER:
                await self.events.put(Delivery(context, current_trace_id(), text))

        runtime = Lifecycle(capture)
        async with connect(socket) as self.client:
            await runtime.start()
            try:
                yield StartedRuntime(runtime)
            finally:
                await runtime.stop()

    async def run(self) -> None:
        private = {self.routes.subject, *self.routes.publish_subjects}
        if self.mesh._private:
            raise ValueError("a manager is already running on this mesh")
        self.mesh._private.update(private)
        try:
            for launch in self.mesh._launches.values():
                self.mesh._check_private(launch.contract)
            await self._serve()
        finally:
            self.mesh._private.clear()

    async def _serve(self) -> None:
        try:
            async with asyncio.TaskGroup() as group:
                intake = group.create_task(self._intake())
                try:
                    while True:
                        timeout = (
                            self.team.tasks.remaining(self.job.opening.task_id)
                            if self.job
                            else None
                        )
                        if timeout == 0:
                            await self._expire()
                            continue
                        try:
                            async with asyncio.timeout(timeout):
                                event = await self.events.get()
                        except TimeoutError:
                            await self._expire()
                            continue
                        if event is None:
                            break
                        await self._dispatch(event)
                finally:
                    intake.cancel()
        finally:
            try:
                await self._finish()
            finally:
                try:
                    if self.agent:
                        await self.agent.stop()
                finally:
                    if self.requester:
                        await self.requester.stop()

    async def _intake(self) -> None:
        started = self.chat.started_at
        async for event in self.chat.inputs():
            if event.actor != self.owner:
                continue
            if isinstance(event, Decision):
                if self.approvals.decide(event):
                    status = "Approval recorded" if event.approve else "Denial recorded"
                    message = f"{status}. Awaiting the caller's outcome."
                else:
                    message = "This card is expired, invalid or already decided."
                if self.events.qsize() < INTAKE_LIMIT:
                    self.events.put_nowait(Notice(event.thread, message))
                continue
            stamp = now()
            self.seen = {
                key: t for key, t in self.seen.items() if t >= stamp - FRESHNESS
            }
            if (
                event.event in self.seen
                or event.order < max(started, stamp - FRESHNESS)
                or event.order > stamp + 5
                or not event.text.strip()
            ):
                continue
            full = len(self.seen) >= MAX_EVENTS
            if not full:
                self.seen[event.event] = event.order
            if full or self.events.qsize() >= INTAKE_LIMIT:
                if self.events.qsize() <= INTAKE_LIMIT:
                    self.events.put_nowait(
                        Notice(event.thread, "Intake full. Please try later.")
                    )
                continue
            if isinstance(event, Reply):
                await self.events.put(event)
            elif self.busy:
                await self.events.put(
                    Notice(
                        event.thread, f"Already working. Reply in thread {self.busy}."
                    )
                )
            else:
                self.busy = event.thread
                await self.events.put(event)
        await self.events.put(None)

    async def _dispatch(
        self, event: Request | Delivery | AgentNotice | Notice | Retired
    ) -> None:
        match event:
            case Notice():
                await self._post(event.thread, Update(event.text))
            case Retired():
                if (
                    self.job
                    and self.agent
                    and self.requester
                    and event.launch in {self.agent.launch_id, self.requester.launch_id}
                ):
                    await self._finish(
                        "Manager connection lost. Check outstanding work."
                    )
            case AgentNotice():
                await self._failure(event)
            case Delivery():
                await self._received(event)
            case Reply():
                await self._reply(event)
            case Request():
                await self._start(event)

    async def _post(self, thread: str, message: Update) -> Post | None:
        try:
            async with asyncio.timeout(30):
                return await self.chat.post(thread, message)
        except Exception:  # noqa: BLE001 - a transport failure leaves publication uncertain
            logger.error("owner post unconfirmed thread=%s", thread)
            return None

    def _notice(self, event: AgentNotice) -> None:
        self.events.put_nowait(event)

    def _watch(self, agent: Agent) -> None:
        agent._launch.task.add_done_callback(
            lambda _: self.events.put_nowait(Retired(agent.launch_id))
        )

    async def _launch(self) -> tuple[Agent, Agent]:
        if self.requester and (
            self.requester._launch.stopped.is_set()
            or self.requester._launch.task.done()
        ):
            await self.requester.stop()
            self.requester = None
        if not self.requester:
            self.requester = await self.mesh.spawn(
                SpawnContract(OWNER, [MANAGER]), self._inbox, on_notice=self._notice
            )
            self._watch(self.requester)
        for name in self.peers:
            peer = next(
                (agent for agent in self.team.members if agent.name == name), None
            )
            if not peer:
                raise ValueError("missing teammate")
            peer._launch.contract.send_subject(MANAGER)
        if self.agent and self.agent in self.team.members:
            return self.requester, self.agent
        self.agent = await self.team.spawn(
            self.routes,
            display_name="Manager",
            purpose="Manage the owner's team",
            harness=self.harness,
            config=self.config,
            can_manage_agents=self.policy,
        )
        self._watch(self.agent)
        return self.requester, self.agent

    async def _start(self, event: Request) -> None:
        # A private channel may only become available on first owner input.
        if self.team.reporting_failures:
            await self.team.reconcile_remote()
        if self.team.tasks.unfinished(OWNER):
            self.busy = None
            await self._post(
                event.thread,
                Update(
                    "Previous work is unconfirmed. Check the host before starting another job."
                ),
            )
            return
        try:
            requester, agent = await self._launch()
        except Exception:  # noqa: BLE001 - report launch failure without leaking provider details
            self.busy = None
            await self._post(
                event.thread,
                Update("Could not start the manager. Check team configuration."),
            )
            return
        if self.guard:
            self.waits.enter_context(
                self.guard.waiting(
                    OWNER, operation(event), operation(event), owner=True
                )
            )
        try:
            sent = await self.mesh.start_task(
                requester,
                agent.name,
                event.text,
                operation_id=operation(event),
                conversation=owner_conversation(),
                budget=self.budget,
                delegates={agent.name: collaboration()},
            )
        except BridgeError:
            self.waits.close()
            await self._post(
                event.thread,
                Update("Task start unconfirmed. Check the host before retrying."),
            )
            raise
        if isinstance(sent, Refused):
            self.waits.close()
            self.busy = None
            await self._post(event.thread, Update(f"Task refused ({sent.code})."))
            return
        self.job = Job(event, sent, cutoff=event.order)
        self.approvals.open(sent.task_id, event.thread)

    async def _received(self, delivery: Delivery) -> None:
        job, context = self.job, delivery.context
        if not job or context.task_id != job.opening.task_id:
            return
        if job.parent:
            if context.conversation_id != job.parent.context.conversation_id:
                return
        elif (
            context.in_reply_to != job.opening.message_id or context.kind != Kind.UPDATE
        ):
            return
        if context.kind == Kind.RESULT:
            if self.guard and not await self.guard.finish(
                context.task_id, Terminal.COMPLETED, context.message_id
            ):
                if not self.guard.remaining(context.task_id):
                    await self._expire()
                else:
                    await self._finish()
                return
            confirmed = await self.team._finish_replies(context.task_id)
            await self._finish(delivery.text if confirmed else REMOTE_UNCONFIRMED)
            return
        if context.status == Status.EXHAUSTED and not await self._awaiting_result(
            context.task_id
        ):
            await self._finish("Task budget exhausted.")
            return
        message = (
            Question(delivery.text)
            if context.kind == Kind.QUESTION
            else Update(delivery.text)
        )
        post = await self._post(job.root.thread, message)
        if not post or post.order <= job.cutoff:
            await self._finish(
                "Manager post unconfirmed. Further replies cannot be applied."
            )
            return
        job.parent, job.actions, job.cutoff = delivery, context.actions, post.order
        early, job.early = job.early, []
        for reply in early:
            await self._reply(reply, early=True)

    async def _reply(self, event: Reply, *, early: bool = False) -> None:
        job = self.job
        if not job or job.root.thread != event.thread:
            await self._post(event.thread, Update("No active job here. Send a new DM."))
            return
        if not job.parent:
            if len(job.early) >= MAX_EARLY or event.order <= job.cutoff:
                await self._post(
                    event.thread,
                    Update("Direction not applied. Retry after the first update."),
                )
                return
            job.early.append(event)
            job.cutoff = event.order
            await self._post(event.thread, Update("Waiting for the manager."))
            return
        if not early and event.order <= job.cutoff:
            await self._post(
                event.thread,
                Update("Stale reply. Reply again to the latest manager message."),
            )
            return
        kind = Kind.ANSWER if any(a.kind == Kind.ANSWER for a in job.actions) else STEER
        if not any(a.kind == kind for a in job.actions):
            await self._post(
                event.thread, Update("No available reply. Direction not applied.")
            )
            return
        job.cutoff = max(event.order, job.cutoff)
        try:
            with bind_trace(job.parent.trace):
                sent = await self.client.reply(
                    kind,
                    event.text,
                    parent=job.parent.context,
                    operation_id=operation(event),
                )
        except BridgeError:
            await self._finish("Direction unconfirmed. Check the work before retrying.")
            return
        if isinstance(sent, Refused):
            if sent.code == Reason.TURNS and await self._awaiting_result(
                job.opening.task_id
            ):
                await self._post(
                    event.thread, Update(f"Direction not applied ({sent.code}).")
                )
                return
            if sent.code in {
                Reason.TURNS,
                Reason.EXPIRED,
                Reason.HOPS,
                Reason.EXHAUSTED,
            }:
                await self._finish(f"Direction not applied ({sent.code}).")
            else:
                await self._post(
                    event.thread,
                    Update(
                        f"Direction not applied ({sent.code}). Check the latest message."
                    ),
                )
            return
        job.actions = sent.actions
        await self._post(event.thread, Update("Sent to the manager."))

    async def _expire(self) -> None:
        if (
            self.guard
            and self.job
            and not await self.guard.finish(self.job.opening.task_id, Terminal.EXPIRED)
        ):
            await self._finish()
            return
        await self._finish("The task deadline expired.")

    async def _awaiting_result(self, key: UUID) -> bool:
        if not self.guard:
            return False
        task = self.guard.history.cached(key)
        if not task or not task.turns_exhausted:
            return False
        return not await self.guard.finish(key, Terminal.EXHAUSTED)

    async def _failure(self, event: AgentNotice) -> None:
        notice = event.notice
        if not self.job or not self.agent:
            return
        if (
            notice.task_id == self.job.opening.task_id
            and notice.kind == NoticeKind.BUDGET_EXHAUSTED
            and notice.reason in {Reason.TURNS, Reason.EXPIRED}
        ):
            if notice.reason == Reason.EXPIRED and self.guard:
                await self._expire()
                return
            if notice.reason == Reason.TURNS and await self._awaiting_result(
                self.job.opening.task_id
            ):
                return
            if notice.reason == Reason.TURNS and not await self.team._finish_replies(
                self.job.opening.task_id
            ):
                await self._finish(REMOTE_UNCONFIRMED)
            else:
                await self._finish(f"Work stopped ({notice.reason}).")
            return
        if (
            event.name in self.team.tasks.remotes
            and self.team.tasks.bound(
                self.job.opening.task_id, event.name, event.launch_id
            )
            and notice.task_id in (None, self.job.opening.task_id)
            and notice.kind
            in {
                NoticeKind.TURN_FAILED,
                NoticeKind.TURN_INTERRUPTED,
                NoticeKind.UNCONFIRMED,
                NoticeKind.SIDECAR_EXITED,
                NoticeKind.OVERFLOW,
            }
        ):
            await self._finish(REMOTE_UNCONFIRMED)
            return
        if event.launch_id not in {
            self.agent.launch_id,
            self.requester.launch_id if self.requester else None,
        }:
            return
        if (
            notice.kind == NoticeKind.SIDECAR_EXITED
            or self.agent._launch.stopped.is_set()
        ):
            await self._finish("Manager connection lost. Check outstanding work.")
        elif notice.task_id == self.job.opening.task_id:
            if (
                notice.kind == NoticeKind.BUDGET_EXHAUSTED
                and notice.reason in {Reason.HOPS, Reason.EXHAUSTED}
                and self.job.parent
                and notice.conversation_id != self.job.parent.context.conversation_id
            ):
                return
            if notice.kind in {
                NoticeKind.BUDGET_EXHAUSTED,
                NoticeKind.TURN_FAILED,
                NoticeKind.TURN_INTERRUPTED,
                NoticeKind.OVERFLOW,
            }:
                await self._finish(f"Work stopped ({notice.reason or notice.kind}).")

    async def _finish(self, text: str | None = None) -> None:
        self.waits.close()
        if not self.job:
            return
        job = self.job
        try:
            await self.team.release_children(job.opening.task_id)
            await self.team.reconcile_remote(job.opening.task_id)
        finally:
            self.approvals.close()
        self.job = None
        self.busy = None
        if text:
            if job.early:
                text += " Queued directions were not applied."
            await self._post(job.root.thread, Update(text))
