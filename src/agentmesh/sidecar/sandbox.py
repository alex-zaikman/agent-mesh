"""Own one dedicated handoff, settlement and verified release."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager, suppress
from uuid import UUID, uuid4

from agentmesh.contract.protocol import MAX_FRAME_BYTES, Received
from agentmesh.contract.relay import Start
from agentmesh.logs.context import current_delivery, message_context
from agentmesh.runtimes.lifecycle import join_operation
from agentmesh.runtimes.sandbox import Sandbox, SandboxRuntime, UnresolvedAllocation
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.link import AgentLink, Settlement
from agentmesh.sidecar.notices import Notice, NoticeKind
from agentmesh.sidecar.session import Session


@asynccontextmanager
async def endpoint(
    sock: socket.socket,
) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
    reader, writer = await asyncio.open_unix_connection(
        sock=sock, limit=MAX_FRAME_BYTES
    )
    try:
        yield reader, writer
    finally:
        writer.close()
        await writer.wait_closed()


async def cleanup(sandbox: Sandbox, timeout: float) -> None:
    """Retain compute until interruption and provider clearance allow stop."""
    sandbox.interrupt()
    try:
        async with asyncio.timeout(timeout):
            await sandbox.stop()
            if sandbox.allocation.stopped and not sandbox.allocation.result:
                await sandbox.release()
                await sandbox.destroy()
    except (Exception, asyncio.CancelledError) as error:
        with suppress(Exception):
            await sandbox.unresolved(type(error).__name__)
        raise UnresolvedAllocation(sandbox.allocation.name) from error


async def recover(runtime: SandboxRuntime, timeout: float) -> None:
    try:
        async for sandbox in runtime.pending():
            await cleanup(sandbox, timeout)
    except UnresolvedAllocation:
        raise
    except (Exception, asyncio.CancelledError) as error:
        raise UnresolvedAllocation("allocation recovery incomplete") from error


class DedicatedTurns:
    def __init__(
        self,
        runtime: SandboxRuntime,
        link: AgentLink,
        settings: SidecarSettings,
        dispatching: Callable[[], bool],
        report: Callable[[Notice], None],
    ) -> None:
        self.runtime = runtime
        self.link = link
        self.settings = settings
        self.dispatching = dispatching
        self.report = report
        self.active: Sandbox | None = None
        self.work: asyncio.Task[None] | None = None
        self.draining: asyncio.Task[None] | None = None
        self.cancelled = False
        self.deadline = 0.0

    @property
    def attempt(self) -> UUID | None:
        return self.active.allocation.attempt if self.active else None

    def live(self) -> bool:
        return (
            not self.cancelled
            and self.active is not None
            and self.dispatching()
            and asyncio.get_running_loop().time() < self.deadline
        )

    def interrupt(self) -> bool:
        if self.active is None:
            return False
        if self.cancelled:
            return True
        if not self.work or self.work.done():
            return False
        self.cancelled = True
        self.active.interrupt()
        self.work.cancel()
        return True

    async def run(self) -> None:
        item = self.link.inbox
        if item is None:
            return
        window = await self.link.prepare()
        if not window or not self.dispatching():
            return
        loop = asyncio.get_running_loop()
        self.deadline = min(
            loop.time() + min(window.remaining, self.settings.turn_timeout),
            self.link.delivery_deadline or float("inf"),
        )
        self.link.turn_active = True
        self.link.ready.clear()
        self.cancelled = False
        sandbox = self.runtime.new(uuid4())
        self.active = sandbox
        self.work = asyncio.create_task(self._execute(sandbox))
        success = False
        try:
            await self.work
            success = True
            self.link.settle(Settlement.ACK)
        except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 - settle the attempt
            while isinstance(error, ExceptionGroup) and len(error.exceptions) == 1:
                error = error.exceptions[0]
            kind = (
                NoticeKind.TURN_INTERRUPTED
                if isinstance(error, (TimeoutError, asyncio.CancelledError))
                else NoticeKind.TURN_FAILED
            )
            self.report(Notice.from_failure(kind, error, envelope_id=item.envelope.id))
        finally:
            self.work = None
            self.link.withdraw(item)
            self.link.wake = None
            try:
                await cleanup(sandbox, self.settings.shutdown_timeout)
            except UnresolvedAllocation:
                self.link.settle(Settlement.LEAVE_PENDING)
                raise
            finally:
                if self.draining is not None:
                    await join_operation(self.draining)
                    self.draining = None
                self.active = None
            if not success:
                self.link.settle(Settlement.RETRY)
            self.link.turn_active = False
            self.link.notify()

    async def _execute(self, sandbox: Sandbox) -> None:
        async with asyncio.timeout_at(self.deadline):
            if not self.live():
                raise TimeoutError
            await sandbox.allocate()
            await sandbox.prepare_bridge(self.deadline)
            # A cancelled session can still be draining a task journal write.
            session = asyncio.create_task(self._handoff(sandbox))
            try:
                await asyncio.shield(session)
            except asyncio.CancelledError:
                session.cancel()
                self.draining = session
                raise
            if not self.live():
                raise TimeoutError

    async def _handoff(self, sandbox: Sandbox) -> None:
        left, right = socket.socketpair()
        with left, right:
            async with endpoint(left) as local, endpoint(right) as remote:
                wake = await self.link.claim(
                    lambda: self.live() and sandbox.can_start(), wake=True
                )
                if wake is None:
                    raise InterruptedError("handoff refused")
                with message_context(wake):
                    await self._run_session(sandbox, wake, *local, *remote)

    async def _run_session(
        self,
        sandbox: Sandbox,
        wake: Received,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        peer: asyncio.StreamReader,
        output: asyncio.StreamWriter,
    ) -> None:
        self.link.wake = wake
        session = Session(
            reader,
            writer,
            self.link,
            queue_bytes=self.settings.socket_queue_bytes,
            turn_live=self.live,
        )
        delivery = current_delivery()
        assert delivery is not None
        start = Start(
            challenge=uuid4(),
            delivery=delivery,
            correlation_id=wake.correlation_id,
            payload=wake.payload,
        )
        if not self.live():
            raise TimeoutError
        sandbox.start(start)
        self.link.observe_wake(wake)
        async with asyncio.TaskGroup() as group:
            group.create_task(session.run())
            await sandbox.exchange(peer, output)
            output.write_eof()
