"""Run the trusted Core NATS sidecar for one agent."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from pathlib import Path

from agentmesh.bus.client import Connection, ConnectionState, Subscription, connect
from agentmesh.bus.errors import ConnectionClosed
from agentmesh.contract.errors import ContractError
from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.contract.spawn import SpawnContract
from agentmesh.settings.wire import WireSettings
from agentmesh.sidecar.link import AgentLink
from agentmesh.sidecar.session import Session

logger = logging.getLogger(__name__)


@asynccontextmanager
async def serve(
    contract: SpawnContract,
    path: Path,
    url: str,
    *,
    user: str | None = None,
    password: str | None = None,
    token: str | None = None,
    inbox_prefix: str | None = None,
) -> AsyncGenerator[None]:
    """Serve a private, fresh socket using trusted, contract-derived credentials."""
    if contract.durable:
        raise ContractError("the Core sidecar requires a non-durable contract")
    lifetime = Lifetime()
    broker = connect(
        url,
        user=user,
        password=password,
        token=token,
        inbox_prefix=inbox_prefix,
        on_disconnect=lifetime.disconnected,
        reconnect=False,
        bounded_close=True,
    )
    async with lifetime.open(contract, path, broker, WireSettings()):
        yield


class Lifetime:
    """Own the listener, all child tasks, and the connection through shutdown."""

    def __init__(self) -> None:
        self._ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._stopped = asyncio.Event()

    @asynccontextmanager
    async def open(
        self,
        contract: SpawnContract,
        path: Path,
        broker: AbstractAsyncContextManager[Connection],
        settings: WireSettings,
    ) -> AsyncGenerator[None]:
        """Hand over the ready socket and join its owner on exit."""
        owner = asyncio.create_task(self._run(contract, path, broker, settings))
        try:
            await asyncio.wait(
                (self._ready, owner), return_when=asyncio.FIRST_COMPLETED
            )
            if owner.done():
                owner.result()
                raise ConnectionClosed
            yield
        finally:
            await self._stop(owner)

    async def _stop(self, owner: asyncio.Task[None]) -> None:
        """Cancel incomplete startup or let the running listener shut down."""
        self._stopped.set()
        if not self._ready.done() and not owner.done():
            owner.cancel()
            await asyncio.gather(owner, return_exceptions=True)
            return
        await owner

    async def disconnected(self, state: ConnectionState) -> None:
        """Stop on the first broker-loss notice."""
        if not self._stopped.is_set():
            logger.warning("Sidecar broker connection closed")
            self._stopped.set()

    async def _run(
        self,
        contract: SpawnContract,
        path: Path,
        broker: AbstractAsyncContextManager[Connection],
        settings: WireSettings,
    ) -> None:
        """Serve only after subscriptions have completed a broker round trip."""
        async with broker as bus:
            subscriptions = [
                await bus.subscribe(sub.subject, queue=sub.queue_group)
                for sub in contract.subscriptions
            ]
            await bus.flush()
            link = AgentLink(contract, bus, settings.unknown_fields)
            await self._listen(path, link, subscriptions)

    async def _listen(
        self, path: Path, link: AgentLink, subscriptions: list[Subscription]
    ) -> None:
        group = asyncio.TaskGroup()

        def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            if self._stopped.is_set():
                writer.transport.abort()
                return
            group.create_task(Session(reader, writer, link).run())

        if path.exists(follow_symlinks=False):
            raise FileExistsError(path)
        server = await asyncio.start_unix_server(
            accept, path, limit=MAX_FRAME_BYTES, start_serving=False
        )
        async with server, group:
            readers = [
                group.create_task(self._receive(sub, link)) for sub in subscriptions
            ]
            try:
                await server.start_serving()
                if not self._stopped.is_set():
                    self._ready.set_result(None)
                await self._stopped.wait()
            finally:
                self._stopped.set()
                server.close()
                server.abort_clients()
                for reader in readers:
                    reader.cancel()

    async def _receive(self, subscription: Subscription, link: AgentLink) -> None:
        try:
            await link.receive(subscription)
        except ConnectionClosed:
            await self.disconnected(ConnectionState.CLOSED)
