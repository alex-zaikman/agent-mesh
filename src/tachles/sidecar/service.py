"""Run the trusted sidecar for one agent."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager, nullcontext, suppress
from pathlib import Path

from tachles.bus.client import (
    Connection,
    ConnectionState,
    Message,
    Subscription,
    connect,
)
from tachles.bus.errors import ConnectionClosed
from tachles.contract.errors import ContractError
from tachles.contract.protocol import MAX_FRAME_BYTES
from tachles.contract.spawn import SpawnContract
from tachles.contract.trace import new_trace_id
from tachles.logs.context import bind_trace, without_request_context
from tachles.proc.tasks import retrieve_failure
from tachles.runtimes.errors import LifecycleError
from tachles.runtimes.lifecycle import join_shutdown
from tachles.runtimes.sandbox import SandboxFactory
from tachles.settings.sidecar import SidecarSettings
from tachles.settings.wire import WireSettings
from tachles.sidecar.durable import receive
from tachles.sidecar.generation import RuntimeFactory
from tachles.sidecar.grants import ProfiledFactory
from tachles.sidecar.link import AgentLink
from tachles.sidecar.notices import Notice, NoticeKind
from tachles.sidecar.session import Session
from tachles.sidecar.storage import Authority as StateAuthority
from tachles.sidecar.supervisor import Supervisor
from tachles.sidecar.tasks import Tasks

logger = logging.getLogger(__name__)


@asynccontextmanager
async def serve(
    contract: SpawnContract,
    path: Path,
    url: str,
    *,
    tasks: Tasks,
    settings: SidecarSettings | None = None,
    user: str | None = None,
    password: str | None = None,
    token: str | None = None,
    inbox_prefix: str | None = None,
) -> AsyncGenerator[None]:
    """Serve a private, fresh socket using trusted, contract-derived credentials."""
    lifetime = Lifetime(tasks)
    async with lifetime.open(
        contract,
        path,
        url,
        settings=settings,
        user=user,
        password=password,
        token=token,
        inbox_prefix=inbox_prefix,
    ):
        yield


@asynccontextmanager
async def serve_supervised(
    contract: SpawnContract,
    path: Path,
    url: str,
    factory: RuntimeFactory,
    *,
    tasks: Tasks,
    settings: SidecarSettings | None = None,
    on_notice: Callable[[Notice], None] | None = None,
    transport_closed: asyncio.Event | None = None,
    consumers: tuple[str, ...] | None = None,
    state: StateAuthority | None = None,
    on_replacement: Callable[[], None] | None = None,
    user: str | None = None,
    password: str | None = None,
    token: str | None = None,
    inbox_prefix: str | None = None,
) -> AsyncGenerator[Supervisor]:
    """Start one supervised runtime after opening the broker and bridge socket."""
    lifetime = Lifetime(
        tasks, factory, on_notice, transport_closed, on_replacement, consumers, state
    )
    async with lifetime.open(
        contract,
        path,
        url,
        settings=settings,
        user=user,
        password=password,
        token=token,
        inbox_prefix=inbox_prefix,
    ):
        yield lifetime.require_supervisor()


class ServiceShutdownTimeout(TimeoutError):
    """The sidecar lost confirmation that its runtime stopped."""


class Lifetime:
    """Own the listener, all child tasks, and the connection through shutdown."""

    def __init__(
        self,
        tasks: Tasks,
        factory: RuntimeFactory | None = None,
        on_notice: Callable[[Notice], None] | None = None,
        transport_closed: asyncio.Event | None = None,
        on_replacement: Callable[[], None] | None = None,
        consumers: tuple[str, ...] | None = None,
        state: StateAuthority | None = None,
    ) -> None:
        self._tasks = tasks
        self._profiles = (
            factory.profiles if isinstance(factory, ProfiledFactory) else frozenset()
        )
        self._dedicated = isinstance(factory, SandboxFactory)
        self._ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._stopped = asyncio.Event()
        self.supervisor = (
            Supervisor(factory, on_notice, self._stopped, on_replacement)
            if factory is not None
            else None
        )
        self._transport_closed = transport_closed
        self._state = state
        self._consumers = consumers
        self._link: AgentLink | None = None
        self._runtime_owner: asyncio.Task[None] | None = None

    @asynccontextmanager
    async def open(
        self,
        contract: SpawnContract,
        path: Path,
        url: str,
        *,
        settings: SidecarSettings | None,
        user: str | None,
        password: str | None,
        token: str | None,
        inbox_prefix: str | None,
    ) -> AsyncGenerator[None]:
        """Hand over the ready service and join its owner on exit."""
        if contract.state and (not self._state or self._dedicated):
            raise ContractError("state backend required")
        if not self._consumers:
            contract.require_core()
        if settings is None:
            settings = SidecarSettings()
        owner = asyncio.create_task(
            self._run(
                contract, path, url, user, password, token, inbox_prefix, settings
            ),
            context=without_request_context(),
        )
        try:
            await asyncio.wait(
                (self._ready, owner), return_when=asyncio.FIRST_COMPLETED
            )
            if owner.done():
                owner.result()
                raise ConnectionClosed
            yield
        finally:
            self._stop()
            if (
                self._runtime_owner is None
                and not self._ready.done()
                and not owner.done()
            ):
                owner.cancel()
                with suppress(asyncio.CancelledError):
                    await join_shutdown(owner)
            else:
                await join_shutdown(owner)

    def require_supervisor(self) -> Supervisor:
        if self.supervisor is None:
            raise LifecycleError("sidecar requires a supervised runtime")
        return self.supervisor

    def _active_link(self) -> AgentLink:
        if self._link is None:
            raise LifecycleError("sidecar link is not active")
        return self._link

    def _stop(self) -> None:
        if self._stopped.is_set():
            return
        self._stopped.set()
        if self.supervisor is not None and self._runtime_owner is not None:
            self.supervisor.stop(self._runtime_owner, self._active_link())

    async def disconnected(self, state: ConnectionState) -> None:
        """Stop on the first broker-loss notice."""
        if not self._stopped.is_set():
            if self.supervisor is not None:
                self.supervisor.disconnected = True
            logger.warning("Sidecar broker connection closed")
            self._stop()

    def _can_dispatch(self) -> bool:
        return not self._stopped.is_set() and (
            self.supervisor is None or self.supervisor.can_dispatch()
        )

    def _receive_ordered(self, message: Message) -> None:
        if self._stopped.is_set():
            return
        link = self._active_link()
        supervisor = self.require_supervisor()
        item = link.decode(message)
        if item is not None and not link.offer(item):
            envelope = item.envelope
            with bind_trace(new_trace_id(), message_id=envelope.id):
                supervisor.report(
                    Notice(NoticeKind.OVERFLOW, envelope.id, task_id=envelope.task_id)
                )

    async def _run(
        self,
        contract: SpawnContract,
        path: Path,
        url: str,
        user: str | None,
        password: str | None,
        token: str | None,
        inbox_prefix: str | None,
        settings: SidecarSettings,
    ) -> None:
        try:
            await self._serve_transport(
                contract, path, url, user, password, token, inbox_prefix, settings
            )
        finally:
            if self._transport_closed is not None:
                self._transport_closed.set()
            await self._join_runtime(settings)

    async def _serve_transport(
        self,
        contract: SpawnContract,
        path: Path,
        url: str,
        user: str | None,
        password: str | None,
        token: str | None,
        inbox_prefix: str | None,
        settings: SidecarSettings,
    ) -> None:
        supervised = self.supervisor is not None
        async with connect(
            url,
            user=user,
            password=password,
            token=token,
            inbox_prefix=inbox_prefix,
            on_disconnect=self.disconnected,
            reconnect=False,
            bounded_close=True,
            on_core_message=self._receive_ordered
            if supervised and not contract.durable
            else None,
        ) as bus:
            wire = WireSettings()
            link = AgentLink(
                contract,
                bus,
                wire.unknown_fields,
                tasks=self._tasks,
                capacity=settings.inbox_capacity if supervised else 1,
                can_dispatch=self._can_dispatch,
                io_timeout=wire.io_timeout,
                stream=settings if self._consumers is not None else None,
                report=self.supervisor.report if self.supervisor else None,
            )
            self._link = link
            link.dedicated = self._dedicated
            link.turn_timeout = settings.turn_timeout
            link.reply_required = settings.reply_required
            subscriptions = [
                await bus.subscribe(sub.subject, queue=sub.queue_group)
                for sub in contract.subscriptions
                if not sub.durable
            ]
            await bus.flush()
            try:
                with self._tasks.register(
                    contract.name, link.send, self._profiles, link.notify
                ):
                    await self._listen(
                        path,
                        bus,
                        link,
                        [] if supervised else subscriptions,
                        settings,
                    )
            finally:
                self._stop()
                link.discard()

    async def _listen(
        self,
        path: Path,
        bus: Connection,
        link: AgentLink,
        subscriptions: list[Subscription],
        settings: SidecarSettings,
    ) -> None:
        group = asyncio.TaskGroup()
        sessions: dict[asyncio.Task[None], Session] = {}

        def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            if self._stopped.is_set() or (
                self.supervisor is not None and not self.supervisor.accepts_sessions()
            ):
                writer.transport.abort()
                return
            session = Session(
                reader,
                writer,
                link,
                queue_bytes=settings.socket_queue_bytes,
                state=self._state,
            )
            task = group.create_task(session.run())
            sessions[task] = session
            task.add_done_callback(sessions.pop)

        async def close_sessions() -> None:
            for session in sessions.values():
                session.close()
            await asyncio.gather(*sessions)

        server = None
        if not self._dedicated:
            if path.exists(follow_symlinks=False):
                raise FileExistsError(path)
            server = await asyncio.start_unix_server(
                accept, path, limit=MAX_FRAME_BYTES, start_serving=False
            )
        async with server or nullcontext(), group:
            readers = [
                group.create_task(self._receive(sub, link)) for sub in subscriptions
            ]
            if self._consumers:
                readers.append(
                    group.create_task(
                        receive(
                            bus,
                            self._consumers,
                            link,
                            settings,
                            self.require_supervisor().report,
                        )
                    )
                )
            try:
                if server:
                    await server.start_serving()
                if not self._stopped.is_set():
                    if self.supervisor is None:
                        self._ready.set_result(None)
                        await self._stopped.wait()
                    else:
                        self._runtime_owner = asyncio.create_task(
                            self.supervisor.run(
                                path, link, self._ready, close_sessions, settings
                            )
                        )
                        stop = group.create_task(self._stopped.wait())
                        await asyncio.wait(
                            (self._runtime_owner, stop),
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        stop.cancel()
            finally:
                self._stop()
                if server:
                    server.close()
                    server.abort_clients()
                for reader in readers:
                    reader.cancel()

    async def _join_runtime(self, settings: SidecarSettings) -> None:
        if self._runtime_owner is not None:
            owner = self._runtime_owner
            if self.supervisor is None or not self.supervisor.stalled:
                remaining = settings.shutdown_timeout
                if self.supervisor and self.supervisor.shutdown_deadline is not None:
                    remaining = max(
                        0,
                        self.supervisor.shutdown_deadline
                        - asyncio.get_running_loop().time(),
                    )
                await asyncio.wait((owner,), timeout=remaining)
            if not owner.done():
                owner.add_done_callback(retrieve_failure)
                if self.supervisor is not None:
                    forced = asyncio.create_task(self.supervisor.stop_runtime())
                    forced.add_done_callback(retrieve_failure)
                raise ServiceShutdownTimeout("sidecar runtime did not stop")
            if not owner.cancelled():
                owner.result()

    async def _receive(self, subscription: Subscription, link: AgentLink) -> None:
        try:
            await link.receive(subscription)
        except ConnectionClosed:
            await self.disconnected(ConnectionState.CLOSED)
