"""A mesh of issued agents, so a permission test can say who speaks and who hears."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from functools import wraps

from agentmesh.broker.directory import Credential, Directory
from agentmesh.broker.server import RunningServer, ServerLog, local_server
from agentmesh.bus.client import Connection, Subscription, connect
from agentmesh.contract.spawn import SpawnContract
from tests.toolkit.clients import carried, queued
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned

_MARK = b"mark"
_PUBLISH_VIOLATION = "Publish Violation - Subject"
_RELOADED = "Reloaded server configuration"


class Ear:
    """What one subscription has heard."""

    def __init__(self, subscription: Subscription) -> None:
        self._subscription = subscription

    async def payload(self) -> bytes:
        """Return the next payload."""
        message = await self._subscription.next(timeout=HUNG_TEST_GUARD)
        return message.payload

    async def pending(self) -> tuple[bytes, ...]:
        """Return payloads already waiting. Nothing waiting is an empty tuple."""
        messages = await queued(self._subscription)
        return tuple(message.payload for message in messages)

    async def until(self, marker: bytes) -> None:
        """Wait until `marker` arrives."""
        await carried(self._subscription, marker, timeout=HUNG_TEST_GUARD)


class Agent:
    """One signed-in user."""

    def __init__(
        self, server: RunningServer, connection: Connection, credential: Credential
    ) -> None:
        self.server = server
        self.connection = connection
        self.credential = credential

    @property
    def subject(self) -> str:
        """Return this agent's own subject."""
        contract = self.credential.contract
        assert contract is not None
        return contract.subject

    async def listen(self, subject: str, *, queue: str | None = None) -> Ear:
        """Listen on `subject`, in `queue` when this delivery is shared."""
        subscription = await self.connection.subscribe(subject, queue=queue)
        return Ear(subscription)

    async def ready(self) -> None:
        """Wait until the server has the subscriptions opened so far."""
        await self.connection.flush()

    async def say(self, subject: str, payload: bytes) -> None:
        """Publish `payload` on `subject`."""
        await self.connection.publish(subject, payload)

    async def flush(self) -> None:
        """Wait until the server has this agent's queued publishes."""
        await self.connection.flush()

    async def caught_up(self, listener: Agent, inbox: Ear) -> None:
        """Wait until `listener` has a mark sent after this agent's earlier publishes.

        The mark travels on `listener`'s own subject, which is the only subject
        every issued agent may hear. `inbox` is that subscription.
        """
        await self.say(listener.subject, _MARK)
        await inbox.until(_MARK)

    async def refused(self, subject: str, payload: bytes = b"nope") -> bool:
        """Publish `payload` and report whether the server refused `subject`."""
        start = self.server.log.mark()
        await self.say(subject, payload)
        await self.flush()
        return _violation(self.server.log, start, subject)

    async def refused_listen(self, subject: str) -> bool:
        """Subscribe to `subject` and report whether the server refused it."""
        start = self.server.log.mark()
        await self.listen(subject)
        await self.flush()
        return any(
            "Violation" in line and subject in line
            for line in self.server.log.since(start)
        )


class Mesh:
    """One server and the directory of users issued for this test."""

    def __init__(self, server: RunningServer) -> None:
        self.server = server
        self.directory = Directory(server)

    async def issue(
        self,
        contract: SpawnContract,
        password: str | None = None,
        *,
        wait: float | None = None,
    ) -> Credential:
        """Install `contract` and return its credential."""
        return await self.directory.issue(contract, password, wait=wait)

    async def revoke(
        self, credential: Credential, *, wait: float | None = None
    ) -> None:
        """Remove `credential`'s user."""
        await self.directory.revoke(credential, wait=wait)

    @property
    def operator(self) -> Credential:
        """Return the provisioning user confirmed by the last reload."""
        return self.directory.operator_credential()

    def mark(self) -> int:
        """Return a point in the server log later checks can start from."""
        return self.server.log.mark()

    def reloaded(self, start: int) -> bool:
        """Report whether a reload completed after `start`."""
        return any(_RELOADED in line for line in self.server.log.since(start))

    def violation(self, start: int, subject: str) -> bool:
        """Report whether `subject` was refused after `start`."""
        return _violation(self.server.log, start, subject)

    @asynccontextmanager
    async def signed_in(self, credential: Credential) -> AsyncGenerator[Agent]:
        """Sign `credential` in for the length of the block."""
        async with _connection(self.server.url, credential) as connection:
            yield Agent(self.server, connection, credential)

    @asynccontextmanager
    async def accepted(
        self, credential: Credential | None = None
    ) -> AsyncGenerator[Connection]:
        """Connect, wait until the server accepts it, and yield the connection.

        No credential is an anonymous connection.
        """
        async with _connection(self.server.url, credential) as connection:
            await connection.flush()
            yield connection


def mesh_test(
    *, jetstream: bool = False
) -> Callable[[Callable[..., Awaitable[None]]], Callable[..., Awaitable[None]]]:
    """Open a mesh for the test. The hung-test guard is not the proof."""

    def decorate(
        test: Callable[..., Awaitable[None]],
    ) -> Callable[..., Awaitable[None]]:
        @wraps(test)
        async def run(self: object) -> None:
            async with stage(jetstream=jetstream) as mesh:
                await test(self, mesh)

        # Pytest follows __wrapped__ and would ask for a fixture named mesh.
        del run.__wrapped__
        return run

    return decorate


@asynccontextmanager
async def stage(*, jetstream: bool = False) -> AsyncGenerator[Mesh]:
    """Run a server and its directory until the block ends."""
    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        local_server(pinned(jetstream=jetstream)) as server,
    ):
        yield Mesh(server)


def _connection(
    url: str, credential: Credential | None
) -> AbstractAsyncContextManager[Connection]:
    if credential is None:
        return connect(url, reconnect=False)
    return connect(
        url,
        user=credential.user,
        password=credential.password,
        inbox_prefix=credential.inbox_prefix,
        reconnect=False,
    )


def _violation(log: ServerLog, start: int, subject: str) -> bool:
    return any(
        _PUBLISH_VIOLATION in line and subject in line for line in log.since(start)
    )
