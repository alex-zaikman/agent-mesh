"""Serialize team membership and authorized child operations on the host."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass, replace
from functools import partial
from pathlib import Path
from uuid import UUID, uuid7

from tachles.contract.errors import SendRefused
from tachles.contract.protocol import Manage, Received
from tachles.contract.spawn import SpawnContract
from tachles.contract.team import (
    Action,
    ChildInfo,
    ManagementResult,
    ManagementStatus,
    Participant,
    ReplaceAgent,
    SpawnAgent,
    StopAgent,
    TeamView,
    Topic,
    project,
)
from tachles.database.tasks import JournalUnavailable
from tachles.logs.context import without_request_context
from tachles.runtimes.errors import LifecycleError
from tachles.runtimes.harness.api import Harness, load_harness
from tachles.runtimes.harness.runner import Observer, atomic_write
from tachles.sidecar.generation import RuntimeFactory
from tachles.sidecar.ledger import drain
from tachles.sidecar.management import Authority
from tachles.sidecar.notices import Notice, NoticeKind
from tachles.sidecar.state import Task
from tachles.spawner.agent import Agent, AgentNotice
from tachles.spawner.approvals import Approvals
from tachles.spawner.consent import ReportingFailed
from tachles.spawner.errors import AgentNameInUse
from tachles.spawner.harness import HarnessConfig, prepare
from tachles.spawner.mesh import Mesh
from tachles.spawner.mutations import Reservation
from tachles.spawner.operations import agent_owned
from tachles.spawner.policy import HarnessProfile, ManagementPolicy
from tachles.spawner.remote import Proxy, binding
from tachles.spawner.transport import RemoteLink, RemoteUnavailable
from tachles.telemetry import context as ot
from tachles.telemetry import names

logger = logging.getLogger(__name__)


def _host() -> None:
    if agent_owned.get():
        raise LifecycleError("team operations require host authority")


@dataclass
class Candidate:
    contract: SpawnContract
    metadata: Participant
    config: HarnessConfig | None
    policy: ManagementPolicy | None
    path: Path | None
    workspace_files: frozenset[Path]
    factory: RuntimeFactory
    notice: Callable[[AgentNotice], None] | None
    authority: Authority
    proxy: Proxy | None = None
    parent: UUID | None = None
    origin: UUID | None = None
    request: SpawnAgent | None = None
    depth: int = 0

    def child_request(self) -> SpawnAgent:
        if self.request is None:
            raise LifecycleError("team member was not spawned by a manager")
        return self.request


@dataclass
class Member:
    agent: Agent
    spec: Candidate
    authority: Authority

    def info(self) -> ChildInfo:
        request = self.spec.child_request()
        return ChildInfo(
            name=request.name,
            launch_id=self.agent.launch_id,
            harness=request.harness,
            role=request.role,
            purpose=request.purpose,
            lifetime=request.lifetime,
            status="registered" if self.authority.ready else "stopping",
        )


class Team:
    def __init__(
        self,
        mesh: Mesh,
        *,
        topics: Sequence[Topic] = (),
        profiles: Mapping[str, HarnessProfile] | None = None,
        capacity: int | None = None,
        approvals: Approvals | None = None,
        on_notice: Callable[[AgentNotice], None] | None = None,
    ) -> None:
        _host()
        if capacity is not None and capacity < 1:
            raise ValueError("capacity must be positive")
        self.approvals = approvals
        self._on_notice = on_notice
        self.mesh = mesh
        self.tasks = mesh._tasks
        self._context = without_request_context()
        self._members: dict[UUID, Member] = {}
        self._proxies: dict[str, Proxy] = {}
        self._watchers: set[asyncio.Task[None]] = set()
        self._lock = asyncio.Lock()
        self._topics = tuple(topics)
        self._profiles = dict(profiles or {})
        self._capacity = capacity
        self._pending: set[asyncio.Task[ManagementResult]] = set()
        self._cleanup: set[asyncio.Task[None]] = set()
        self._timers: dict[UUID, asyncio.TimerHandle] = {}
        mesh._close_teams.append(self._close)

    @property
    def members(self) -> tuple[Agent, ...]:
        """Return a host-only snapshot of live handles, including persistent children."""
        _host()
        return tuple(m.agent for m in self._members.values() if m.authority.ready)

    def _current(self, agent: Agent) -> Member:
        member = self._members.get(agent.launch_id)
        if (
            not member
            or member.agent is not agent
            or self.mesh._launches.get(agent.name) is not agent._launch
        ):
            raise ValueError("stale team member")
        return member

    def _view(self, spec: Candidate) -> TeamView:
        roster = {
            m.spec.contract: m.spec.metadata
            for m in self._members.values()
            if m.agent.name != spec.contract.name and m.authority.ready
        }
        roster[spec.contract] = spec.metadata
        return project(spec.contract, roster, self._topics)

    def view_for(self, agent: Agent) -> TeamView:
        _host()
        return self._view(self._current(agent).spec)

    def _refresh(self) -> None:
        failures = []
        for member in self._members.values():
            spec = member.spec
            if not spec.path:
                continue
            try:
                atomic_write(spec.path, self._view(spec).model_dump_json())
            except OSError as error:
                failures.append(error)
                try:
                    spec.path.unlink(missing_ok=True)
                except OSError as cleanup:
                    failures.append(cleanup)
        if failures:
            raise ExceptionGroup("view update failed", failures)

    def _prepare(
        self,
        contract: SpawnContract,
        *,
        display_name: str,
        purpose: str,
        harness: str | Harness,
        config: HarnessConfig,
        options: Mapping[str, object] | None = None,
        can_manage_agents: ManagementPolicy | None = None,
        on_turn: Observer | None = None,
        on_notice: Callable[[AgentNotice], None] | None = None,
        old: Member | None = None,
        fresh: bool = False,
    ) -> Candidate:
        self.mesh._require_admission(contract, old.agent._launch if old else None)
        if old and contract.name != old.agent.name:
            raise ValueError("replacement name must match")
        if (
            not old
            and self._capacity is not None
            and len(self._members) >= self._capacity
        ):
            raise ValueError("team capacity reached")
        _, workspace = self.mesh._check_paths(config, contract.name if old else None)
        policy = can_manage_agents
        if policy and (
            not policy.profiles <= self._profiles.keys() or self._capacity is None
        ):
            raise ValueError("configure profiles and a finite team capacity")
        path = self.mesh._view_path()
        spec = prepare(
            contract,
            harness,
            config,
            options,
            path,
            on_turn,
            policy.actions if policy else frozenset(),
            policy.identity() if policy else "",
            fresh,
        )
        auth = Authority(spec.actions, partial(self._dispatch, contract.name))
        if self.approvals:
            auth.approve = partial(self.approvals.request, contract.name, auth)
            spec = replace(spec, approvals=True)
            if config.native_approvals:
                spec = replace(
                    spec,
                    gate=partial(
                        self.approvals.request, contract.name, auth, native=True
                    ),
                    report=self.approvals.report,
                )
        files = frozenset(workspace / path for path in spec.provider.workspace_files)
        for file in files - (old.spec.workspace_files if old else frozenset()):
            if file.exists(follow_symlinks=False) or (
                file.parent.exists(follow_symlinks=False) and not file.parent.is_dir()
            ):
                raise ValueError("harness workspace conflict")
        candidate = Candidate(
            contract,
            Participant(name=contract.name, display_name=display_name, purpose=purpose),
            config,
            policy,
            path,
            files,
            self.mesh._builder(spec),
            on_notice,
            auth,
        )
        self.mesh._check_factory(contract, candidate.factory)
        self._view(candidate)
        return candidate

    async def attach_remote(
        self,
        link: RemoteLink,
        owner: str,
        participant: Participant,
        contract: SpawnContract,
        *,
        on_notice: Callable[[AgentNotice], None] | None = None,
    ) -> Agent:
        _host()
        route = binding(owner, contract)
        name = contract.name
        if participant.name != name or (
            self.approvals and owner != self.approvals.owner
        ):
            raise ValueError("remote identity mismatch")
        async with self._lock:
            if name in self.mesh._launches:
                raise AgentNameInUse(name)
            if self._capacity is not None and len(self._members) >= self._capacity:
                raise ValueError("team capacity reached")
            identity = route.requester, link.host, link.peer, owner
            reserved = self.tasks.remotes.get(name)
            if reserved is not None and reserved != identity:
                raise ValueError("reserved remote route")
            auth = Authority(frozenset(), partial(self._dispatch, name))
            proxy = Proxy(link, route, self.tasks, auth, self.approvals)
            spec = Candidate(
                contract,
                participant,
                None,
                None,
                None,
                frozenset(),
                proxy.start,
                on_notice,
                auth,
                proxy,
            )
            self.tasks.remotes[name] = identity
            try:
                member = await self._join(spec)
            except BaseException:
                if reserved is None:
                    del self.tasks.remotes[name]
                raise
            self._proxies[name] = proxy
            watcher = asyncio.create_task(
                self._watch_remote(member, proxy), context=self._context.copy()
            )
            self._watchers.add(watcher)
            watcher.add_done_callback(self._watchers.discard)
            return member.agent

    async def _finish_replies(self, task: UUID) -> bool:
        # Manager may see a result before its sender receives the receipt.
        pending = set()
        timeout = self.tasks.remaining(task)
        for proxy in self._proxies.values():
            if proxy.unconfirmed == task:
                return False
            wake = proxy.auth.wake
            if wake and wake.task_id == task and proxy.replies:
                timeout = min(timeout, proxy.session.link.lease)
                pending.update(proxy.replies.values())
        if not pending:
            return True
        done, missing = await asyncio.wait(pending, timeout=timeout)
        if missing or not all(reply.result() for reply in done):
            logger.warning("remote receipt unconfirmed task=%s", task)
            return False
        return True

    async def wait_remote(self, agent: Agent, message_id: UUID) -> None:
        """Confirm the current or most recently finished turn before shutdown."""
        _host()
        proxy = self._current(agent).spec.proxy
        if not proxy:
            raise ValueError("expected remote worker")
        if proxy.completed == message_id:
            return
        if not proxy.auth.wake or proxy.auth.wake.id != message_id:
            raise RemoteUnavailable
        await proxy.finished.wait()
        if proxy.completed != message_id:
            raise RemoteUnavailable

    async def _watch_remote(self, member: Member, proxy: Proxy) -> None:
        await proxy.session.closed.wait()
        if member.authority.ready and not self.mesh._closed:
            if self._on_notice:
                self._on_notice(
                    AgentNotice(
                        self.mesh.mesh_id,
                        member.agent.name,
                        member.agent.launch_id,
                        Notice(NoticeKind.SIDECAR_EXITED),
                        uuid7(),
                        uuid7(),
                    )
                )
            await self._stop_handle(member.agent)

    async def spawn(
        self,
        contract: SpawnContract,
        *,
        display_name: str,
        purpose: str,
        harness: str | Harness,
        config: HarnessConfig,
        options: Mapping[str, object] | None = None,
        can_manage_agents: ManagementPolicy | None = None,
        on_turn: Observer | None = None,
        on_notice: Callable[[AgentNotice], None] | None = None,
    ) -> Agent:
        _host()
        async with self._lock:
            spec = self._prepare(
                contract,
                display_name=display_name,
                purpose=purpose,
                harness=harness,
                config=config,
                options=options,
                can_manage_agents=can_manage_agents,
                on_turn=on_turn,
                on_notice=on_notice,
            )
            return (await self._join(spec)).agent

    async def replace(
        self,
        agent: Agent,
        contract: SpawnContract,
        *,
        display_name: str,
        purpose: str,
        harness: str | Harness,
        config: HarnessConfig,
        options: Mapping[str, object] | None = None,
        can_manage_agents: ManagementPolicy | None = None,
        on_turn: Observer | None = None,
        on_notice: Callable[[AgentNotice], None] | None = None,
    ) -> Agent:
        _host()
        async with self._lock:
            old = self._current(agent)
            if old.spec.proxy:
                raise ValueError("cannot replace a provisioned worker")
            spec = self._prepare(
                contract,
                display_name=display_name,
                purpose=purpose,
                harness=harness,
                config=config,
                options=options,
                can_manage_agents=can_manage_agents,
                on_turn=on_turn,
                on_notice=on_notice,
                old=old,
                fresh=True,
            )
            if self.mesh._durables:
                await self.mesh._durables.check_replacement(contract)
            await self._retire(old)
            return (await self._join(spec)).agent

    async def _join(
        self, spec: Candidate, reservation: Reservation | None = None
    ) -> Member:
        contract = spec.contract
        paths = None
        if spec.config and spec.path:
            self.mesh._require_admission(contract)
            paths = self.mesh._check_paths(spec.config)
            atomic_write(spec.path, self._view(spec).model_dump_json())
        scope = (
            spec.origin if spec.request and spec.request.lifetime == "task" else None
        )
        auth = spec.authority
        auth.task_id = scope
        auth.ready = reservation is None and not spec.proxy
        self.tasks.authorities[contract.name] = auth
        if paths:
            self.mesh._paths[contract.name] = paths

        def notify(event: AgentNotice) -> None:
            if self._on_notice:
                self._on_notice(event)
            if spec.notice:
                spec.notice(event)

        try:
            agent = await self.mesh.spawn(
                contract,
                spec.factory,
                on_notice=notify if self._on_notice else spec.notice,
            )
        except BaseException:
            if self.tasks.authorities.get(contract.name) is auth:
                del self.tasks.authorities[contract.name]
            if paths:
                self.mesh._release_paths(contract.name, paths)
            if spec.path:
                spec.path.unlink(missing_ok=True)
            raise
        member = Member(agent, spec, auth)
        auth.launch_id = agent.launch_id
        self._members[agent.launch_id] = member
        agent._launch.on_retired = partial(self._removed, member)
        agent._launch.managed_stop = self._stop_handle
        try:
            if spec.proxy:
                if not spec.proxy.session.live():
                    raise RemoteUnavailable
                auth.ready = True
            if reservation:
                await reservation.commit(
                    agent.launch_id,
                    contract,
                    spec.child_request().lifetime,
                    Action.SPAWN in auth.actions,
                    partial(self._promote, member, reservation),
                )
            else:
                self._refresh()
            if scope and scope not in self._timers:
                self._timers[scope] = asyncio.get_running_loop().call_later(
                    self.tasks.remaining(scope),
                    self._expire,
                    scope,
                    context=self._context.copy(),
                )
        except BaseException as failure:
            try:
                await self._retire(member)
            except Exception as error:
                if not isinstance(failure, asyncio.CancelledError):
                    raise
                logger.warning(
                    "retirement failed during cancellation launch=%s error=%s",
                    agent.launch_id,
                    type(error).__name__,
                )
            raise
        return member

    def _promote(self, member: Member, reservation: Reservation) -> None:
        reservation.check()
        self._current(member.agent)
        member.authority.ready = True
        try:
            self._refresh()
        except BaseException:
            member.authority.ready = False
            raise

    async def stop(self, agent: Agent) -> None:
        _host()
        async with self._lock:
            await self._retire(self._current(agent))

    async def _stop_handle(self, agent: Agent) -> None:
        async with self._lock:
            if member := self._members.get(agent.launch_id):
                await self._retire(member)
            else:
                await agent._stop()

    def _removed(self, member: Member) -> None:
        self._members.pop(member.agent.launch_id, None)
        self.tasks.authorities.pop(member.agent.name, None)
        unexpected = member.authority.ready
        member.authority.ready = False
        if not self.mesh._closed and unexpected:
            self._schedule(self._reconcile(member))

    async def _reconcile(self, member: Member) -> None:
        async with self._lock:
            await self._retire(member)

    async def _retire(
        self, *roots: Member, reservation: Reservation | None = None
    ) -> None:
        await drain(self._retire_owned(roots, reservation))

    async def _retire_owned(
        self, roots: tuple[Member, ...], reservation: Reservation | None
    ) -> None:
        # A parent always joins before its children. Persistent children stay live.
        retiring = {m.agent.launch_id: m for m in roots}
        for key, member in self._members.items():
            if member.spec.parent in retiring and member.authority.task_id:
                retiring[key] = member
        for member in retiring.values():
            member.authority.ready = False

        failures: list[Exception] = []
        for member in sorted(retiring.values(), key=lambda m: -m.spec.depth):
            if member.agent.launch_id in self._members:
                try:
                    await member.agent._stop()
                except Exception as error:  # noqa: BLE001 - finish retiring siblings before propagating
                    failures.append(error)
                else:
                    if reservation and member is roots[0]:
                        try:
                            await reservation.retired(
                                member.agent.launch_id,
                                defer=reservation.request.action == Action.STOP,
                            )
                        except JournalUnavailable as error:
                            failures.append(error)
                    logger.info(
                        "team retired launch=%s owner=%s",
                        member.agent.launch_id,
                        member.spec.parent,
                    )
            try:
                if member.spec.path:
                    member.spec.path.unlink(missing_ok=True)
            except OSError as error:
                failures.append(error)
        if not self.mesh._closed:
            try:
                self._refresh()
            except ExceptionGroup as error:
                failures.append(error)
        if len(failures) == 1:
            raise failures[0]
        if failures:
            raise ExceptionGroup("team retirement failed", failures)

    @property
    def reporting_failures(self) -> tuple[ReportingFailed, ...]:
        _host()
        return tuple(
            failure
            for proxy in self._proxies.values()
            if proxy.consent
            for failure in proxy.consent.failures.values()
        )

    async def reconcile_remote(self, task: UUID | None = None) -> None:
        _host()
        for proxy in tuple(self._proxies.values()):
            if proxy.consent:
                await proxy.consent.reconcile(task)

    async def release_children(self, task_id: UUID) -> None:
        _host()
        async with self._lock:
            await drain(self._seal_and_release(task_id))

    async def _seal_and_release(self, task_id: UUID) -> None:
        for member in self._members.values():
            if member.spec.proxy:
                member.spec.proxy.cancel(task_id)
        try:
            await self.tasks.seal(task_id)
        finally:
            await self._release(task_id)

    async def _release(self, task_id: UUID) -> None:
        if timer := self._timers.pop(task_id, None):
            timer.cancel()
        children = [m for m in self._members.values() if m.authority.task_id == task_id]
        if children:
            await self._retire(*children)

    def _expire(self, task_id: UUID) -> None:
        self._schedule(self._release_expired(task_id))

    async def _release_expired(self, task_id: UUID) -> None:
        try:
            await self.release_children(task_id)
        except JournalUnavailable:
            logger.warning("task seal pending storage recovery task=%s", task_id)

    def _schedule(self, work: Coroutine[object, object, None]) -> None:
        task = asyncio.create_task(work, context=self._context.copy())
        self._cleanup.add(task)
        task.add_done_callback(self._finished)

    def _finished(self, task: asyncio.Task[None]) -> None:
        if task.cancelled() or task.exception() is None:
            self._cleanup.discard(task)

    async def _close(self) -> None:
        for watcher in self._watchers:
            watcher.cancel()
        await asyncio.gather(*self._watchers, return_exceptions=True)
        for timer in self._timers.values():
            timer.cancel()
        for pending in self._pending:
            pending.cancel()
        await asyncio.gather(*self._pending, return_exceptions=True)
        await asyncio.gather(*self._cleanup)

    async def _dispatch(
        self, name: str, request: Manage, wake: Received, current: Callable[[], bool]
    ) -> ManagementResult:
        if len(self._pending) >= 64 or self.mesh._closed:
            return ManagementResult(
                result=ManagementStatus.DENIED, operation_id=request.operation_id
            )
        work = asyncio.create_task(
            self._operate(name, request, wake, current), context=self._context.copy()
        )
        self._pending.add(work)
        try:
            return await work
        finally:
            self._pending.discard(work)

    async def _operate(
        self, name: str, request: Manage, wake: Received, current: Callable[[], bool]
    ) -> ManagementResult:
        with ot.operation(
            names.MANAGE,
            parent=self.tasks.opening_context(wake),
        ):
            denied = ManagementResult(
                result=ManagementStatus.DENIED, operation_id=request.operation_id
            )
            try:
                async with (
                    asyncio.timeout(self.tasks.remaining(wake.task_id)),
                    self._lock,
                ):
                    parent = next(
                        (m for m in self._members.values() if m.agent.name == name),
                        None,
                    )
                    if (
                        not parent
                        or not self.tasks.remaining(wake.task_id)
                        or not parent.spec.policy
                        or not current()
                        or not parent.authority.allows(wake.task_id)
                        or request.action not in parent.authority.actions
                    ):
                        return denied
                    children = {
                        key: m
                        for key, m in self._members.items()
                        if m.spec.parent == parent.agent.launch_id
                        and m.authority.task_id in (None, wake.task_id)
                    }
                    if request.action == Action.LIST:
                        return ManagementResult(
                            result=ManagementStatus.OK,
                            children=tuple(
                                sorted(
                                    (m.info() for m in children.values()),
                                    key=lambda c: c.name,
                                )
                            ),
                        )
                    reservation = Reservation(
                        self.tasks, parent.agent.launch_id, wake, request, current, name
                    )
                    if replay := await reservation.reserve(
                        parent.spec.policy.max_creations
                    ):
                        return replay
                    try:
                        return await self._apply(
                            parent, parent.spec.policy, children, reservation
                        )
                    except ValueError, SendRefused, AgentNameInUse:
                        return await reservation.finish(denied)
            except ValueError, SendRefused:
                return denied
            except Exception:  # noqa: BLE001 - do not expose host failures
                logger.warning(
                    "management interrupted operation=%s", request.operation_id
                )
                return ManagementResult(
                    result=ManagementStatus.UNCONFIRMED,
                    operation_id=request.operation_id,
                )

    async def _apply(
        self,
        parent: Member,
        policy: ManagementPolicy,
        children: dict[UUID, Member],
        reservation: Reservation,
    ) -> ManagementResult:
        args = reservation.request.arguments
        old = None
        if isinstance(args, StopAgent):
            old = children.get(args.launch_id)
            if not old or not old.spec.request:
                raise ValueError("unknown child")
            if not isinstance(args, ReplaceAgent):
                reservation.check()
                await self._retire(old, reservation=reservation)
                return await reservation.finish(
                    ManagementResult(
                        result=ManagementStatus.OK,
                        operation_id=args.operation_id,
                        launch_id=args.launch_id,
                    )
                )
            await reservation.check_replacement(old.agent.name)
            changes = args.model_dump(
                exclude_none=True, include={"role", "purpose", "options", "harness"}
            )
            if args.harness and args.harness != old.spec.request.harness:
                changes.setdefault("options", {})
            spawn = old.spec.request.model_copy(update=changes)
            contract = old.spec.contract
        elif isinstance(args, SpawnAgent):
            spawn = args

            def check_grant(task: Task) -> None:
                if parent.agent.name not in task.delegates:
                    raise ValueError("missing delegation grant")

            await self.tasks.mutation(reservation.wake.task_id, check_grant)
            if (
                parent.spec.depth >= policy.max_depth
                or sum(
                    m.spec.parent == parent.agent.launch_id
                    for m in self._members.values()
                )
                >= policy.max_children
            ):
                raise ValueError("child limit reached")
            if policy.worker_names is not None and args.name not in policy.worker_names:
                raise ValueError("unapproved worker name")
            parent.spec.contract.send_subject(args.name)
            if not set(args.peers) <= policy.peers.intersection(self.mesh._launches):
                raise ValueError("unapproved peers")
            future = policy.child.future if policy.child else frozenset()
            contract = SpawnContract(
                args.name, (parent.agent.name, *args.peers, *sorted(future))
            )
        else:
            raise TypeError("unknown mutation")
        if (
            spawn.harness not in policy.profiles
            or spawn.lifetime == "persistent"
            and not policy.persistent
        ):
            raise ValueError("unapproved profile")
        profile = self._profiles[spawn.harness]
        provider = load_harness(profile.harness).model_validate(spawn.options)
        if not profile.accepts(provider):
            raise ValueError("unapproved options")
        config = profile.configure(uuid7())
        from_config = replace(config, role=config.role + "\n" + spawn.role)
        spec = self._prepare(
            contract,
            display_name=spawn.name,
            purpose=spawn.purpose,
            harness=provider,
            config=from_config,
            old=old,
            can_manage_agents=policy.child,
            fresh=True,
        )
        spec.parent = parent.agent.launch_id
        spec.origin = reservation.wake.task_id
        spec.request = spawn
        spec.depth = parent.spec.depth + 1
        reservation.check()
        if old:
            await self._retire(old, reservation=reservation)
            reservation.check()
        await self._join(spec, reservation)
        return reservation.outcome
