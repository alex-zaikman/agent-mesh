"""Run the trusted Core NATS sidecar for one agent."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from pathlib import Path

from agentmesh.bus.client import Connection, ConnectionState, Subscription, connect
from agentmesh.bus.errors import ConnectionClosed
from agentmesh.contract.envelope import decode_envelope
from agentmesh.contract.errors import ContractError, ProtocolError
from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.contract.spawn import SpawnContract
from agentmesh.settings.wire import WireSettings
from agentmesh.sidecar.session import AgentLink, Session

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
    owner = asyncio.create_task(lifetime.run(contract, path, broker, WireSettings()))
    owner.add_done_callback(lifetime.finished)
    try:
        await lifetime.ready.wait()
        if owner.done():
            await owner
        yield
    finally:
        lifetime.stopped.set()
        if not lifetime.ready.is_set():
            owner.cancel()
            await asyncio.gather(owner, return_exceptions=True)
        else:
            await owner


class Lifetime:
    """Own the listener, all child tasks, and the connection through shutdown."""

    def __init__(self) -> None:
        self.ready = asyncio.Event()
        self.stopped = asyncio.Event()

    def finished(self, owner: asyncio.Task[None]) -> None:
        """Wake the startup caller if the owner exited before readiness."""
        self.ready.set()

    async def disconnected(self, state: ConnectionState) -> None:
        """Stop on the first broker-loss notice."""
        if not self.stopped.is_set():
            logger.warning("Sidecar broker connection closed")
            self.stopped.set()

    async def run(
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
            if self.stopped.is_set():
                writer.transport.abort()
                return
            group.create_task(Session(reader, writer, link).run())

        if path.exists(follow_symlinks=False):
            raise FileExistsError(path)
        server = await asyncio.start_unix_server(
            accept, path, limit=MAX_FRAME_BYTES, start_serving=False
        )
        try:
            async with group:
                readers = [
                    group.create_task(self._receive(sub, link)) for sub in subscriptions
                ]
                try:
                    await server.start_serving()
                    if not self.stopped.is_set():
                        self.ready.set()
                    await self.stopped.wait()
                finally:
                    self.stopped.set()
                    server.close()
                    server.abort_clients()
                    for reader in readers:
                        reader.cancel()
        finally:
            await server.wait_closed()
        if not self.ready.is_set():
            raise ConnectionClosed

    async def _receive(self, subscription: Subscription, link: AgentLink) -> None:
        try:
            while True:
                message = await subscription.next(None)
                try:
                    envelope = decode_envelope(message.payload, link.unknown_fields)
                except ProtocolError:
                    logger.warning("Sidecar discarded an invalid broker envelope")
                    continue
                if envelope.target != message.subject:
                    logger.warning(
                        "Sidecar discarded a broker envelope with a mismatched target"
                    )
                    continue
                await link.stage(envelope)
        except ConnectionClosed:
            await self.disconnected(ConnectionState.CLOSED)
