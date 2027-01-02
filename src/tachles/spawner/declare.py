"""Declare a local in-process team and ask a peer for a reply."""

from __future__ import annotations

import asyncio
import atexit
import logging
import shutil
import sys
from collections.abc import Callable, Coroutine, Mapping, Sequence
from contextlib import AsyncExitStack, ExitStack
from contextvars import ContextVar
from dataclasses import dataclass, field
from decimal import Decimal
from os import PathLike
from pathlib import Path
from tempfile import mkdtemp
from time import time
from typing import Literal, Self
from uuid import UUID, uuid7
from weakref import WeakSet

from tachles.bridge.client import BridgeClient
from tachles.bridge.errors import BridgeClosed, RemoteFailure
from tachles.broker.installer import ready_server
from tachles.broker.server import ServerConfig
from tachles.contract import presets
from tachles.contract.conversation import (
    DEFAULT_CEILING,
    Budget,
    Conversation,
    Kind,
    Terminal,
)
from tachles.contract.errors import ContractError
from tachles.contract.protocol import Received, Refused, SendReceipt
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import name_token
from tachles.contract.trace import DeliveryContext, MessageRef
from tachles.database.tasks import JOURNAL_DIRECTORY
from tachles.logs.context import current_delivery, message_context
from tachles.proc.tasks import join_shutdown
from tachles.runtimes.handler import require_async_handler
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.guard import Guard
from tachles.sidecar.notices import NO_REPLY, NoticeKind
from tachles.spawner.agent import Agent, AgentNotice
from tachles.spawner.errors import ServerExited
from tachles.spawner.harness import installed_config
from tachles.spawner.local import on_text
from tachles.spawner.manager import OWNER
from tachles.spawner.mesh import Mesh, open_mesh
from tachles.spawner.placement import (
    Local,
    MicroVMPlacement,
)
from tachles.steering.chat import Chat, Decision, Reply, Request, Update, now

type Grants = Literal["connected", "explicit"]
type Handler = Callable[[str], Coroutine[object, object, str | None]]
type Parent = DeliveryContext | Received | MessageRef
type HarnessName = Literal["codex", "claude", "cursor"]
type SkillPath = str | PathLike[str]
SKILL_FILE = "SKILL.md"
FRESHNESS = 300
FUTURE_SKEW = 5
MAX_EVENTS = 4096
ALREADY_WORKING = "Already working."
REPLY_NOT_APPLIED = "Thread replies are not applied. Send a new DM."
INTAKE_FULL = "Intake full. Please try later."

logger = logging.getLogger(__name__)

PROVIDER_KEYS = (
    "CODEX_API_KEY",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "CURSOR_API_KEY",
    "GROK_BUILD_API_KEY",
)
ASK_APPENDIX = "Hand work on with MCP ask."
RESULT_APPENDIX = "Finish by send_message result to the requester."

_CURRENT: ContextVar[Turn | None] = ContextVar("team_turn", default=None)
_RUNNING: WeakSet[Team] = WeakSet()
# Wait slices let a peer failure surface without cancelling an in-flight wait.
_WAIT_SLICE = 0.05


class AskError(Exception):
    """A team ask failed and named its cause."""


class TurnInterrupted(AskError):
    """The matching guest attempt stopped while its caller awaited a reply."""


@dataclass(frozen=True)
class HarnessMember:
    """A declared Codex, Claude, or Cursor team member."""

    harness: HarnessName
    prompt: str
    env: Mapping[str, str] | None = None
    skills: tuple[Path, ...] = ()


@dataclass
class Member:
    name: str
    handler: Handler | None
    spec: HarnessMember | None = None
    peers: set[str] = field(default_factory=set)


@dataclass
class Turn:
    team: Team
    bridge: BridgeClient
    delivery: Parent
    stashed: list[Received]


class Team:
    """A declaration of agents, peers, and one entry, placed locally or in a MicroVM."""

    def __init__(
        self,
        name: str,
        *,
        transcript: bool = False,
        grants: Grants = "connected",
        clock: Callable[[], float] = time,
        home: str | Path | None = None,
        env: Mapping[str, str] | None = None,
        placement: Local | MicroVMPlacement | None = None,
    ) -> None:
        if grants not in ("connected", "explicit"):
            raise AskError(f"unknown grants {grants!r}")
        self.name = name
        self.transcript = transcript
        self.grants = grants
        self._clock = clock
        self._home = None if home is None else Path(home)
        self._env = dict(env or {})
        self._placement = Local() if placement is None else placement
        self._members: dict[str, Member] = {}
        self._declared: list[str] = []
        self._mentioned: set[str] = set()
        self._entry: str | None = None
        self._mesh: Mesh | None = None
        self._stack: AsyncExitStack | None = None
        self._owner: Agent | None = None
        self._asking = False
        self._start_lock = asyncio.Lock()
        self._posting = False
        self._steer_pending = False
        self._steer_ask: asyncio.Task[None] | None = None
        self._intake: asyncio.Task[None] | None = None
        self._seen: dict[str, Decimal] = {}
        self._reply: asyncio.Future[str] | None = None
        self._failures: dict[UUID, tuple[str, str]] = {}
        self._interruptions: dict[UUID, AgentNotice | None] = {}
        self._causes: dict[UUID, AskError] = {}
        self._failed = asyncio.Event()
        self._turns = 0
        self._idle = asyncio.Event()
        self._idle.set()
        self._host_task: UUID | None = None
        self._store: Path | None = None
        self._owned_store = True
        self._closing: asyncio.Task[None] | None = None
        self._shutdown: asyncio.Task[None] | None = None
        _RUNNING.add(self)

    def agent(self, *, peers: Sequence[str] = ()) -> Callable[[Handler], Handler]:
        """Register the decorated function and undirected edges to `peers`."""
        names = _peer_names(peers)

        def register(handler: Handler) -> Handler:
            self.add(handler.__name__, handler, peers=names)
            return handler

        return register

    def entry(self, marked: Handler | str) -> Handler | str:
        """Mark the only agent a host ask may reach."""
        self._entry = marked if isinstance(marked, str) else marked.__name__
        return marked

    def add(
        self,
        name: str,
        handler_or_spec: Handler | HarnessMember,
        *,
        peers: Sequence[str] = (),
    ) -> None:
        """Register a Python handler or harness member as `name`."""
        names = _peer_names(peers)
        if isinstance(handler_or_spec, HarnessMember):
            spec: HarnessMember | None = handler_or_spec
            handler: Handler | None = None
        else:
            spec = None
            handler = handler_or_spec
            require_async_handler(handler)
        self._declared.append(name)
        self._mentioned.update(names)
        if name not in self._members:
            self._members[name] = Member(name, handler, spec, set(names))
        else:
            self._members[name].peers.update(names)

    def connect(self, *, peers: Sequence[str]) -> None:
        """Wire undirected edges among already registered agents."""
        names = _peer_names(peers)
        if len(names) < 2:
            raise AskError("connect needs at least two agents")
        self._mentioned.update(names)
        for left in names:
            member = self._members.get(left)
            if member is None:
                continue
            member.peers.update(name for name in names if name != left)

    async def ask(
        self,
        text: str,
        *,
        to: str | None = None,
        delegates: Mapping[str, Conversation] | None = None,
        budget: Budget | None = None,
    ) -> str:
        """Send `text` to the entry and return the reply."""
        if self._asking or (
            self._steer_pending and asyncio.current_task() is not self._steer_ask
        ):
            raise AskError("an ask is already running")
        self._asking = True
        operation = uuid7()
        waits = ExitStack()
        try:
            entry = self._resolved_entry()
            if to is not None and to != entry:
                raise AskError(f"only the entry may be asked, not {to}")
            await self._ensure_started()
            owner = self._owner
            mesh = self._mesh
            if owner is None or mesh is None:
                raise AskError("team is not running")
            self._reply = asyncio.get_running_loop().create_future()
            self._failed = asyncio.Event()
            guard = self._guard()
            if guard:
                self._host_task = operation
                waits.enter_context(
                    guard.waiting(OWNER, operation, operation, owner=True)
                )
            else:
                self._failures.clear()
                self._causes.clear()
            self._interruptions[operation] = None
            try:
                opened = await mesh.start_task(
                    owner,
                    entry,
                    text,
                    conversation=presets.request_reply(),
                    budget=budget,
                    delegates=self._delegates(delegates),
                    operation_id=operation,
                )
            except BridgeClosed as error:
                if self._mesh is mesh:
                    raise
                raise AskError("team closed while opening task") from error
            if isinstance(opened, Refused):
                raise AskError(str(opened.code))
            self._host_task = opened.task_id
            try:
                reply = await self._await_host(opened, entry)
            except TurnInterrupted:
                raise
            except AskError:
                leftover = self._turns > 0 and self._remaining(opened.task_id) <= 0
                if (
                    not guard
                    and not leftover
                    and (
                        opened.task_id in self._failures
                        or opened.task_id in self._causes
                    )
                ):
                    await self._idle.wait()
                raise
            if not guard:
                await self._idle.wait()
            return reply
        finally:
            waits.close()
            self._forget_wait(operation)
            self._reply = None
            self._host_task = None
            self._asking = False

    async def place(self, text: str, *, to: str | None = None) -> None:
        """Open another task on a running member without waiting for a reply."""
        await self._ensure_started()
        owner = self._owner
        mesh = self._mesh
        if owner is None or mesh is None:
            raise AskError("team is not running")
        target = self._resolved_entry() if to is None else to
        opened = await mesh.start_task(
            owner,
            target,
            text,
            conversation=presets.request_reply(),
            delegates=self._delegates(None),
        )
        if isinstance(opened, Refused):
            raise AskError(str(opened.code))

    async def steer(self, chat: Chat, *, owner: str) -> None:
        """Ask the entry for each owner request and post the reply."""
        if not owner.strip():
            raise AskError("missing owner")
        chat_owner = getattr(chat, "owner", None)
        if isinstance(chat_owner, str) and chat_owner != owner:
            raise AskError(f"chat owner {chat_owner!r} does not match {owner!r}")
        if self._intake is not None:
            raise AskError("steer is already running")
        self._posting = True
        self._intake = asyncio.create_task(self._steer_intake(chat, owner))
        try:
            await self._intake
        finally:
            self._posting = False
            self._intake = None

    async def close(self) -> None:
        """Stop the local mesh this team started."""
        if self._closing is None:
            self._closing = asyncio.create_task(self._close())
        closing = self._closing
        cause = sys.exception()
        try:
            await join_shutdown(closing)
        except ServerExited as error:
            # The foreground group can lose its private broker during cancellation.
            caller = asyncio.current_task()
            if (
                isinstance(cause, asyncio.CancelledError)
                and caller
                and caller.cancelling()
            ):
                logger.warning("Broker exited during cancellation: %s", error)
                raise cause from error
            raise
        finally:
            if (
                self._closing is closing
                and closing.done()
                and not closing.cancelled()
                and closing.exception() is None
            ):
                self._closing = None

    async def _close(self) -> None:
        # A caller unwinding from steer may itself be joining this close.
        intake = self._intake
        if intake is not None:
            intake.cancel()
            await asyncio.gather(intake, return_exceptions=True)
        # Join any startup already under way. New admissions see _closing.
        async with self._start_lock:
            shutdown, self._shutdown = self._shutdown, None
        if shutdown is not None and shutdown is not asyncio.current_task():
            shutdown.cancel()
            await asyncio.gather(shutdown, return_exceptions=True)
        await self._close_mesh()

    async def _close_mesh(self) -> None:
        reply = self._reply
        if (
            isinstance(self._placement, MicroVMPlacement)
            and self._host_task is not None
            and reply is not None
            and not reply.done()
        ):
            reply.set_exception(
                TurnInterrupted(
                    f"{self._resolved_entry()} {NoticeKind.TURN_INTERRUPTED} (team closed)"
                )
            )
        stack = self._stack
        store = self._store
        self._mesh = None
        self._stack = None
        self._owner = None
        self._store = None
        if stack is not None:
            await stack.aclose()
        ask = self._steer_ask
        if ask is not None:
            ask.cancel()
            await asyncio.gather(ask, return_exceptions=True)
            self._steer_ask = None
            self._steer_pending = False
        if store is not None and self._owned_store:
            shutil.rmtree(store, ignore_errors=True)
        self._owned_store = True

    async def __aenter__(self) -> Self:
        await self._ensure_started()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def _ensure_started(self) -> None:
        async with self._start_lock:
            if self._closing is not None:
                raise AskError("team is closing")
            await self._start_mesh()

    async def _start_mesh(self) -> None:
        if self._mesh is not None:
            return
        self._validate()
        if isinstance(self._placement, MicroVMPlacement):
            self._require_microvm(self._placement)
        try:
            executable = ready_server()
        except RuntimeError as error:
            raise AskError(str(error)) from error
        if self._home is None:
            store = Path(mkdtemp(prefix="team-"))
            owned = True
        else:
            store = self._home
            store.mkdir(mode=0o700, parents=True, exist_ok=True)
            owned = False
        stack = AsyncExitStack()
        try:
            mesh = await stack.enter_async_context(
                open_mesh(
                    ServerConfig(executable=executable),
                    settings=SidecarSettings(
                        turn_timeout=DEFAULT_CEILING.timeout, reply_required=True
                    ),
                    default_conversation=presets.request_reply(),
                    budget=Budget(),
                    on_message=self._transcript if self.transcript else None,
                    clock=self._clock,
                    store=store,
                )
            )
            owner = await self._spawn_members(mesh, store)
        except BaseException:
            await stack.aclose()
            if owned:
                shutil.rmtree(store, ignore_errors=True)
            raise
        self._stack = stack
        self._mesh = mesh
        self._owner = owner
        self._store = store
        self._owned_store = owned
        self._shutdown = asyncio.create_task(self._close_on_loop_shutdown())
        atexit.unregister(_close_running)
        atexit.register(_close_running)

    def _guard(self) -> Guard | None:
        tasks = self._mesh._tasks if self._mesh else None
        return tasks if isinstance(tasks, Guard) else None

    async def _spawn_members(self, mesh: Mesh, store: Path) -> Agent:
        entry = self._resolved_entry()
        owner = await mesh.spawn(
            SpawnContract(OWNER, [entry]),
            on_text(self._owner_turn),
            on_notice=self._notice,
        )
        for member in self._members.values():
            peers = set(member.peers)
            if member.name == entry:
                peers.add(OWNER)
            contract = SpawnContract(member.name, sorted(peers))
            if member.spec is None:
                await mesh.spawn(
                    contract,
                    on_text(self._member_turn(member)),
                    on_notice=self._notice,
                )
                continue
            if isinstance(self._placement, MicroVMPlacement):
                keys = _provider_env(self._env, member.spec.env)
                try:
                    guest = await self._placement.prepare(
                        member.name,
                        member.spec.harness,
                        store,
                        _role(member),
                        member.spec.skills,
                        keys,
                    )
                except (RuntimeError, OSError) as error:
                    raise AskError(str(error)) from error
                await mesh.spawn(
                    contract,
                    guest,
                    on_notice=self._notice,
                )
                continue
            try:
                config = installed_config(
                    member.spec.harness,
                    store / member.name,
                    role=_role(member),
                    env=_provider_env(self._env, member.spec.env),
                    trust_workspace=member.spec.harness == "cursor",
                    skills=member.spec.skills,
                )
            except FileNotFoundError as error:
                raise AskError(str(error)) from error
            await mesh.spawn_harness(
                contract,
                harness=member.spec.harness,
                config=config,
                on_notice=self._notice,
            )
        return owner

    async def _close_on_loop_shutdown(self) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if self._shutdown is asyncio.current_task():
                self._shutdown = None
                await self.close()

    def _validate(self) -> None:
        if not self._members:
            raise AskError("team has no agents")
        seen: set[str] = set()
        for name in self._declared:
            self._require_name(name)
            if name in (OWNER, JOURNAL_DIRECTORY):
                raise AskError(f"reserved name {name}")
            if name in seen:
                raise AskError(f"duplicate agent name {name}")
            seen.add(name)
        unknown = (self._mentioned | self._peer_names()) - self._members.keys()
        if unknown:
            raise AskError(f"unknown peer {min(unknown)}")
        if self._entry is not None and self._entry not in self._members:
            raise AskError(f"unknown entry {self._entry}")
        if self._home is not None:
            _require_outside_git(self._home)
        for member in self._members.values():
            if member.spec is not None:
                _require_skills(member.spec.skills)
        self._resolved_entry()

    def _require_microvm(self, placement: MicroVMPlacement) -> None:
        for member in self._members.values():
            spec = member.spec
            if spec is None:
                continue
            if spec.harness == "cursor":
                raise AskError("Cursor members cannot run in a MicroVM")
            keys = _provider_env(self._env, spec.env)
            if spec.harness == "codex" and not (
                keys.get("CODEX_API_KEY") or keys.get("OPENAI_API_KEY")
            ):
                raise AskError("CODEX_API_KEY")
            if spec.harness == "claude" and not keys.get("ANTHROPIC_API_KEY"):
                raise AskError("ANTHROPIC_API_KEY")
        try:
            placement.validate()
        except Exception as error:
            raise AskError(str(error)) from error

    def _peer_names(self) -> set[str]:
        names: set[str] = set()
        for member in self._members.values():
            names.update(member.peers)
        return names

    def _require_name(self, name: str) -> None:
        try:
            name_token(name)
        except ContractError as error:
            raise AskError(str(error)) from error

    def _resolved_entry(self) -> str:
        if self._entry is not None:
            return self._entry
        if len(self._members) == 1:
            return next(iter(self._members))
        raise AskError("missing entry")

    def _delegates(
        self, explicit: Mapping[str, Conversation] | None
    ) -> Mapping[str, Conversation] | None:
        if self.grants == "explicit":
            return explicit
        granted = {
            member.name: presets.request_reply()
            for member in self._members.values()
            if member.peers
        }
        return granted or None

    def _transcript(self, recipient: str, message: Received) -> None:
        print(f"{message.sender} → {recipient} {message.kind} {message.payload}")

    def _notice(self, event: AgentNotice) -> None:
        notice = event.notice
        if notice.task_id is None:
            return
        if notice.kind == NoticeKind.TURN_INTERRUPTED:
            member = self._members.get(event.name)
            if (
                isinstance(self._placement, MicroVMPlacement)
                and member is not None
                and member.spec is not None
                and notice.envelope_id is not None
                and notice.reply_owed is not False
                and notice.operation_id is not None
                and notice.operation_id in self._interruptions
                and self._interruptions[notice.operation_id] is None
            ):
                self._interruptions[notice.operation_id] = event
                self._failed.set()
            return
        if notice.kind != NoticeKind.TURN_FAILED:
            return
        key = self._failure_key(notice.task_id, notice.operation_id)
        if key is None:
            return
        reason = notice.reason or str(notice.kind)
        self._failures[key] = (event.name, reason)
        self._failed.set()
        reply = self._reply
        if reply is not None and not reply.done() and key == self._host_task:
            reply.set_exception(self._task_error(key))

    def _failure_key(self, task: UUID, operation: UUID | None) -> UUID | None:
        if not self._guard():
            return task
        # Each delegation has its own caller, even within the same task.
        return operation if operation and operation in self._interruptions else None

    def _forget_wait(self, operation: UUID) -> None:
        self._failures.pop(operation, None)
        self._causes.pop(operation, None)
        self._interruptions.pop(operation, None)

    def _task_error(self, key: UUID) -> AskError:
        cause = self._causes.get(key)
        if cause is not None:
            return cause
        name, reason = self._failures[key]
        return AskError(f"{name} {NoticeKind.TURN_FAILED} ({reason})")

    def _check_failure(self, key: UUID) -> None:
        if key in self._failures or key in self._causes:
            raise self._task_error(key)

    def _enter_turn(self) -> None:
        self._turns += 1
        self._idle.clear()

    def _leave_turn(self) -> None:
        self._turns -= 1
        if self._turns == 0:
            self._idle.set()

    async def _owner_turn(self, text: str) -> None:
        self._enter_turn()
        try:
            delivery = current_delivery()
            reply = self._reply
            if (
                delivery is not None
                and delivery.task_id == self._host_task
                and reply is not None
                and not reply.done()
            ):
                guard = self._guard()
                if guard and not await guard.finish(
                    delivery.task_id, Terminal.COMPLETED, delivery.message_id
                ):
                    if not reply.done():
                        reply.set_exception(AskError("task closed"))
                    return
                if not reply.done():
                    reply.set_result(text)
        finally:
            self._leave_turn()

    def _member_turn(
        self, member: Member
    ) -> Callable[[str, BridgeClient], Coroutine[object, object, None]]:
        async def turn(text: str, bridge: BridgeClient) -> None:
            delivery = current_delivery()
            if delivery is None:
                raise AskError("ask is only valid inside a turn")
            self._enter_turn()
            try:
                stashed = await self._run_turn(member, bridge, delivery, text)
                for pending in stashed:
                    with message_context(pending):
                        await self._run_turn(member, bridge, pending, pending.payload)
            except AskError as error:
                if key := self._failure_key(delivery.task_id, delivery.operation_id):
                    self._causes[key] = error
                raise
            finally:
                self._leave_turn()

        return turn

    async def _run_turn(
        self,
        member: Member,
        bridge: BridgeClient,
        delivery: Parent,
        text: str,
    ) -> list[Received]:
        state = Turn(self, bridge, delivery, [])
        token = _CURRENT.set(state)
        handler = member.handler
        if handler is None:
            raise AskError("harness members have no python turn")
        try:
            result = await handler(text)
            if result is None:
                return list(state.stashed)
            if not isinstance(result, str):
                raise AskError(f"handler returned {type(result).__name__}")
            sent = await bridge.reply(Kind.RESULT, result, parent=delivery)
            if isinstance(sent, Refused):
                raise AskError(str(sent.code))
            return list(state.stashed)
        finally:
            _CURRENT.reset(token)

    def _check_interruption(self, sent: SendReceipt, peer: str) -> None:
        event = self._interruptions.get(sent.operation_id)
        if event is None or event.name != peer:
            return
        notice = event.notice
        if notice.task_id == sent.task_id and notice.envelope_id == sent.message_id:
            raise TurnInterrupted(f"{peer} {notice.kind} ({notice.reason})")

    async def _await_host(self, opened: SendReceipt, entry: str) -> str:
        reply = self._reply
        if reply is None or self._mesh is None:
            raise AskError("team is not running")
        while True:
            if reply.done():
                return reply.result()
            self._check_interruption(opened, entry)
            self._check_failure(opened.task_id)
            remaining = self._remaining(opened.task_id)
            if remaining <= 0:
                if guard := self._guard():
                    await guard.finish(opened.task_id, Terminal.EXPIRED)
                raise AskError("timeout waiting for entry")
            timeout = min(remaining, _WAIT_SLICE)
            self._failed = asyncio.Event()
            failed = asyncio.create_task(self._failed.wait())
            try:
                await asyncio.wait(
                    {reply, failed},
                    timeout=timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if not failed.done():
                    failed.cancel()
                    await asyncio.gather(failed, return_exceptions=True)

    def _remaining(self, task_id: UUID) -> float:
        mesh = self._mesh
        if mesh is None:
            return 0
        return mesh.remaining(task_id)

    async def _steer_intake(self, chat: Chat, owner: str) -> None:
        await self._ensure_started()
        started = chat.started_at
        async for event in chat.inputs():
            await self._steer_event(chat, owner, started, event)

    async def _steer_event(
        self,
        chat: Chat,
        owner: str,
        started: Decimal,
        event: Request | Reply | Decision,
    ) -> None:
        if isinstance(event, Decision):
            return
        if event.actor != owner:
            return
        stamp = now()
        self._seen = {
            key: seen for key, seen in self._seen.items() if seen >= stamp - FRESHNESS
        }
        if (
            not event.text.strip()
            or event.event in self._seen
            or event.order < max(started, stamp - FRESHNESS)
            or event.order > stamp + FUTURE_SKEW
        ):
            return
        if len(self._seen) >= MAX_EVENTS:
            await self._steer_post(chat, event.thread, INTAKE_FULL)
            return
        self._seen[event.event] = event.order
        if isinstance(event, Reply):
            await self._steer_post(chat, event.thread, REPLY_NOT_APPLIED)
            return
        if self._asking or self._steer_pending:
            await self._steer_post(chat, event.thread, ALREADY_WORKING)
            return
        self._steer_pending = True
        self._steer_ask = asyncio.create_task(self._steer_answer(chat, event))

    async def _steer_answer(self, chat: Chat, event: Request) -> None:
        try:
            try:
                text = await self.ask(event.text)
            except AskError as error:
                text = str(error)
            # The mesh ask is finished; a later DM that already sees the reply
            # must be able to start the next ask while this post is in flight.
            self._steer_pending = False
            if self._posting:
                await self._steer_post(chat, event.thread, text)
        finally:
            self._steer_pending = False
            if self._steer_ask is asyncio.current_task():
                self._steer_ask = None

    async def _steer_post(self, chat: Chat, thread: str, text: str) -> None:
        if not self._posting:
            return
        try:
            await chat.post(thread, Update(text))
        except Exception:
            logger.exception("failed to post steer reply")


async def ask(peer: str, text: str) -> str:
    """Ask `peer` from the current turn and return the reply text."""
    state = _CURRENT.get()
    delivery = current_delivery()
    if state is None or delivery is None:
        raise AskError("ask is only valid inside a turn")
    remaining = state.team._remaining(delivery.task_id)
    if remaining <= 0:
        raise AskError("expired")
    # The guest may stop before the bridge returns its receipt.
    operation = uuid7()
    state.team._interruptions[operation] = None
    try:
        sent = await state.bridge.delegate(peer, text, operation_id=operation)
        if isinstance(sent, Refused):
            raise AskError(str(sent.code))
        return await _await_peer(state, sent, peer)
    finally:
        state.team._forget_wait(operation)


async def _await_peer(state: Turn, sent: SendReceipt, peer: str) -> str:
    guard = state.team._guard()
    key = sent.operation_id if guard else sent.task_id
    while True:
        state.team._check_interruption(sent, peer)
        state.team._check_failure(key)
        remaining = state.team._remaining(sent.task_id)
        if remaining <= 0:
            raise AskError(f"timeout waiting for {peer}")
        timeout = min(remaining, _WAIT_SLICE)
        if guard:
            try:
                message = await state.bridge.wait_reply(timeout, sent.message_id)
            except RemoteFailure as error:
                state.team._check_failure(key)
                if error.detail == NoticeKind.TURN_FAILED:
                    raise AskError(f"{peer} {NoticeKind.TURN_FAILED}") from error
                if error.detail != NO_REPLY:
                    raise
                raise AskError(
                    f"{peer} {NoticeKind.TURN_FAILED} ({NO_REPLY})"
                ) from error
        else:
            message = await state.bridge.wait(timeout)
        if message is None:
            continue
        if message.in_reply_to == sent.message_id:
            return message.payload
        state.stashed.append(message)


def codex(
    prompt: str,
    *,
    skills: SkillPath | Sequence[SkillPath] = (),
    env: Mapping[str, str] | None = None,
) -> HarnessMember:
    """Declare a Codex team member."""
    return HarnessMember("codex", prompt, env, _skill_paths(skills))


def claude(
    prompt: str,
    *,
    skills: SkillPath | Sequence[SkillPath] = (),
    env: Mapping[str, str] | None = None,
) -> HarnessMember:
    """Declare a Claude team member."""
    return HarnessMember("claude", prompt, env, _skill_paths(skills))


def cursor(
    prompt: str,
    *,
    skills: SkillPath | Sequence[SkillPath] = (),
    env: Mapping[str, str] | None = None,
) -> HarnessMember:
    """Declare a Cursor team member."""
    return HarnessMember("cursor", prompt, env, _skill_paths(skills))


def _peer_names(peers: Sequence[str]) -> tuple[str, ...]:
    if isinstance(peers, str):
        raise AskError("peers must be a sequence of names")
    return tuple(peers)


def _provider_env(
    team: Mapping[str, str], member: Mapping[str, str] | None
) -> dict[str, str]:
    merged: dict[str, str] = {}
    for source in (team, member or {}):
        for key in PROVIDER_KEYS:
            if key in source:
                merged[key] = source[key]
    return merged


def _skill_paths(skills: SkillPath | Sequence[SkillPath]) -> tuple[Path, ...]:
    items: Sequence[SkillPath]
    if isinstance(skills, (str, PathLike)):
        items = (skills,)
    else:
        items = skills
    return tuple(Path(item).expanduser().resolve() for item in items)


def _require_skills(skills: Sequence[Path]) -> None:
    named: dict[str, Path] = {}
    for path in skills:
        if not path.is_dir():
            raise AskError(f"skill path {path} is missing")
        if not (path / SKILL_FILE).is_file():
            raise AskError(f"skill path {path} is missing {SKILL_FILE}")
        previous = named.get(path.name)
        if previous is not None:
            raise AskError(f"duplicate skill name {path.name}: {previous} and {path}")
        named[path.name] = path


def _require_outside_git(home: Path) -> None:
    current = home.resolve()
    for parent in (current, *current.parents):
        if (parent / ".git").exists():
            raise AskError(f"home {current} is inside a git work tree")


def _role(member: Member) -> str:
    spec = member.spec
    if spec is None:
        raise AskError("python members have no harness role")
    peers = ", ".join(sorted(member.peers)) if member.peers else "none"
    return f"{spec.prompt}\nPeers: {peers}.\n{ASK_APPENDIX}\n{RESULT_APPENDIX}"


def _close_running() -> None:
    running = [team for team in list(_RUNNING) if team._mesh is not None]
    if not running:
        return
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        asyncio.run(_close_all(running))


async def _close_all(teams: list[Team]) -> None:
    for team in teams:
        await team.close()


atexit.register(_close_running)
