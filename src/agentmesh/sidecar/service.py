"""Run the trusted Core NATS sidecar for one agent."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from agentmesh.bus.client import ConnectionState, Message, Subscription, connect
from agentmesh.bus.errors import ConnectionClosed
from agentmesh.contract.errors import ContractError
from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.contract.spawn import SpawnContract
from agentmesh.runtimes.lifecycle import join_shutdown
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.settings.wire import WireSettings
from agentmesh.sidecar.generation import RuntimeFactory
from agentmesh.sidecar.link import AgentLink
from agentmesh.sidecar.notices import Notice, NoticeKind
from agentmesh.sidecar.session import Session
from agentmesh.sidecar.supervisor import Supervisor

logger = logging.getLogger(__name__)


@asynccontextmanager
async def serve(
    contract: SpawnContract,
    path: Path,
    url: str,
    *,
    settings: SidecarSettings | None = None,
    user: str | None = None,
    password: str | None = None,
    token: str | None = None,
    inbox_prefix: str | None = None,
) -> AsyncGenerator[None]:
    """Serve a private, fresh socket using trusted, contract-derived credentials."""
    lifetime = Lifetime()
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
    settings: SidecarSettings | None = None,
    on_notice: Callable[[Notice], None] | None = None,
    user: str | None = None,
    password: str | None = None,
    token: str | None = None,
    inbox_prefix: str | None = None,
) -> AsyncGenerator[Supervisor]:
    """Start one supervised runtime after opening the broker and bridge socket."""
    lifetime = Lifetime(factory, on_notice)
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
        assert lifetime.supervisor is not None
        yield lifetime.supervisor


class Lifetime:
    """Own the listener, all child tasks, and the connection through shutdown."""

    def __init__(
        self,
        factory: RuntimeFactory | None = None,
        on_notice: Callable[[Notice], None] | None = None,
    ) -> None:
        self._ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._stopped = asyncio.Event()
        self.supervisor = (
            Supervisor(factory, on_notice, self._stopped)
            if factory is not None
            else None
        )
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
        if contract.durable:
            raise ContractError("the Core sidecar requires a non-durable contract")
        if settings is None:
            settings = SidecarSettings()
        owner = asyncio.create_task(
            self._run(
                contract, path, url, user, password, token, inbox_prefix, settings
            )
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

    def _stop(self) -> None:
        if self._stopped.is_set():
            return
        self._stopped.set()
        if self.supervisor is not None and self._runtime_owner is not None:
            assert self._link is not None
            self.supervisor.stop(self._runtime_owner, self._link)

    async def disconnected(self, state: ConnectionState) -> None:
        """Stop on the first broker-loss notice."""
        if not self._stopped.is_set():
            logger.warning("Sidecar broker connection closed")
            self._stop()

    def _can_dispatch(self) -> bool:
        return not self._stopped.is_set() and (
            self.supervisor is None or self.supervisor.can_dispatch()
        )

    def _receive_ordered(self, message: Message) -> None:
        if self._stopped.is_set():
            return
        assert self._link is not None and self.supervisor is not None
        envelope = self._link.decode(message)
        if envelope is not None and not self._link.offer(envelope):
            self.supervisor.report(Notice(NoticeKind.OVERFLOW, envelope.id))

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
            on_core_message=self._receive_ordered if supervised else None,
        ) as bus:
            link = AgentLink(
                contract,
                bus,
                WireSettings().unknown_fields,
                capacity=settings.inbox_capacity if supervised else 1,
                can_dispatch=self._can_dispatch,
            )
            self._link = link
            subscriptions = [
                await bus.subscribe(sub.subject, queue=sub.queue_group)
                for sub in contract.subscriptions
            ]
            await bus.flush()
            try:
                await self._listen(
                    path,
                    link,
                    [] if supervised else subscriptions,
                    settings.socket_queue_bytes,
                )
            finally:
                self._stop()
                link.discard()

    async def _listen(
        self,
        path: Path,
        link: AgentLink,
        subscriptions: list[Subscription],
        socket_queue_bytes: int,
    ) -> None:
        group = asyncio.TaskGroup()
        sessions: dict[asyncio.Task[None], Session] = {}

        def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            if self._stopped.is_set() or (
                self.supervisor is not None and not self.supervisor.accepts_sessions()
            ):
                writer.transport.abort()
                return
            session = Session(reader, writer, link, queue_bytes=socket_queue_bytes)
            task = group.create_task(session.run())
            sessions[task] = session
            task.add_done_callback(sessions.pop)

        async def close_sessions() -> None:
            for session in sessions.values():
                session.close()
            await asyncio.gather(*sessions)

        if path.exists(follow_symlinks=False):
            raise FileExistsError(path)
        server = await asyncio.start_unix_server(
            accept, path, limit=MAX_FRAME_BYTES, start_serving=False
        )
        result: BaseException | None = None
        async with server, group:
            readers = [
                group.create_task(self._receive(sub, link)) for sub in subscriptions
            ]
            try:
                await server.start_serving()
                if not self._stopped.is_set():
                    if self.supervisor is None:
                        self._ready.set_result(None)
                        await self._stopped.wait()
                    else:
                        self._runtime_owner = asyncio.create_task(
                            self.supervisor.run(path, link, self._ready, close_sessions)
                        )
                        (result,) = await asyncio.gather(
                            self._runtime_owner, return_exceptions=True
                        )
                        if (
                            isinstance(result, asyncio.CancelledError)
                            and self._stopped.is_set()
                        ):
                            result = None
            finally:
                self._stop()
                server.close()
                server.abort_clients()
                for reader in readers:
                    reader.cancel()
        if result is not None:
            raise result

    async def _receive(self, subscription: Subscription, link: AgentLink) -> None:
        try:
            await link.receive(subscription)
        except ConnectionClosed:
            await self.disconnected(ConnectionState.CLOSED)
