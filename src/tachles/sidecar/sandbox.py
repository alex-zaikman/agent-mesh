"""Own one dedicated handoff, settlement and verified release."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from secrets import token_urlsafe
from uuid import UUID, uuid4

from tachles.contract.protocol import MAX_FRAME_BYTES, Received
from tachles.contract.relay import Start
from tachles.credentials.grants import Grant, GrantDenied
from tachles.credentials.proxy import ProviderProxy
from tachles.logs.context import message_context
from tachles.proc.tasks import join_shutdown
from tachles.runtimes.lifecycle import join_operation
from tachles.runtimes.microvm import MicroVMRuntime
from tachles.runtimes.sandbox import (
    AllocationMode,
    Sandbox,
    SandboxRuntime,
    UnresolvedAllocation,
)
from tachles.runtimes.vfkit import Job
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.diagnostics import Diagnostics
from tachles.sidecar.grants import Grants
from tachles.sidecar.link import AgentLink, Settlement
from tachles.sidecar.notices import NO_REPLY, Notice, NoticeKind
from tachles.sidecar.processing import DeliveryScope
from tachles.sidecar.session import Session
from tachles.sidecar.state import Incoming
from tachles.sidecar.tasks import Handoff, Preparation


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


async def cleanup(
    sandbox: Sandbox,
    timeout: float,
    grants: Grants | None = None,
    grant: Grant | None = None,
) -> None:
    """Retain compute until interruption and provider clearance allow stop."""
    sandbox.interrupt()
    try:
        async with asyncio.timeout(timeout):
            row = sandbox.allocation
            if row.mode == AllocationMode.PROFILED and row.sandbox_id:
                if grants is None:
                    raise UnresolvedAllocation(row.name)
                try:
                    # Leave part of shutdown for one verified containment stop.
                    async with asyncio.timeout(timeout * 0.8):
                        await grants.revoke(sandbox, grant)
                except Exception, asyncio.CancelledError:
                    await sandbox.stop()
                    raise
            await sandbox.stop()
            if sandbox.allocation.stopped and not sandbox.allocation.result:
                await sandbox.release()
                await sandbox.destroy()
    except (Exception, asyncio.CancelledError) as error:
        with suppress(Exception):
            await sandbox.unresolved(type(error).__name__)
        raise UnresolvedAllocation(sandbox.allocation.name) from error


async def finish_attempt(
    sandbox: Sandbox,
    deadline: float,
    grants: Grants | None = None,
    grant: Grant | None = None,
    proxy_drain: Awaitable[None] | None = None,
) -> None:
    """Join both resources without letting a proxy failure cancel compute cleanup."""
    remaining = max(0, deadline - asyncio.get_running_loop().time())
    if proxy_drain is None:
        await cleanup(sandbox, remaining, grants, grant)
        return
    stop = asyncio.create_task(cleanup(sandbox, remaining, grants, grant))
    try:
        async with asyncio.timeout_at(deadline):
            await proxy_drain
    except BaseException as proxy_error:
        try:
            await join_shutdown(stop)
        except UnresolvedAllocation as error:
            raise UnresolvedAllocation(sandbox.allocation.name) from BaseExceptionGroup(
                "compute and provider cleanup failed", [error, proxy_error]
            )
        raise
    await join_shutdown(stop)


async def recover(
    runtime: SandboxRuntime, timeout: float, grants: Grants | None = None
) -> None:
    try:
        async for sandbox in runtime.pending():
            await cleanup(sandbox, timeout, grants)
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
        grants: Grants | None = None,
    ) -> None:
        self.grants = grants
        self.grant: Grant | None = None
        self.placeholder = ""
        self.diagnostics: Diagnostics | None = None
        self.proxy: ProviderProxy | None = None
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
        self.stop_by: float | None = None

    @property
    def attempt(self) -> UUID | None:
        return self.active.allocation.attempt if self.active else None

    def live(self) -> bool:
        return (
            not self.cancelled
            and (self.grant is None or datetime.now(UTC) < self.grant.deadline)
            and self.active is not None
            and self.dispatching()
            and asyncio.get_running_loop().time() < self.deadline
        )

    def interrupt(self, deadline: float | None = None) -> bool:
        if self.active is None:
            return False
        if self.cancelled:
            return True
        if not self.work or self.work.done():
            return False
        self.cancelled = True
        self.stop_by = (
            deadline
            if deadline is not None
            else asyncio.get_running_loop().time() + self.settings.shutdown_timeout
        )
        self.active.interrupt()
        self.work.cancel()
        return True

    async def run(self) -> None:
        item = self.link.inbox
        if item is None:
            return
        with DeliveryScope(self.link.generation) as delivery:
            window = await self.link.prepare()
            if not window or not self.dispatching():
                return
            delivery.begin(item)
            await self._run_attempt(item, window, delivery)

    async def _run_attempt(
        self, item: Incoming, window: Preparation, delivery: DeliveryScope
    ) -> None:
        loop = asyncio.get_running_loop()
        self.deadline = min(
            loop.time() + min(window.remaining, self.settings.turn_timeout),
            self.link.delivery_deadline or float("inf"),
        )
        self.stop_by = None
        self.link.turn_active = True
        self.link.ready.clear()
        self.cancelled = False
        self.grant = None
        sandbox = self.runtime.new(
            uuid4(),
            AllocationMode.PROFILED if window.profile else AllocationMode.PROVIDER_FREE,
        )
        self.active = sandbox
        if isinstance(self.runtime, MicroVMRuntime):
            self.diagnostics = Diagnostics(
                delivery.span, sandbox.allocation.attempt, self.link.name
            )
        unresolved = False
        self.work = asyncio.create_task(
            self._execute(sandbox, item.envelope.task_id, window.profile, delivery)
        )
        outcome = Settlement.RETRY
        pending: Notice | None = None
        try:
            await self.work
        except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 - settle the attempt
            while isinstance(error, ExceptionGroup) and len(error.exceptions) == 1:
                error = error.exceptions[0]
            if isinstance(error, GrantDenied):
                outcome = Settlement.TERM
            kind = (
                NoticeKind.TURN_INTERRUPTED
                if isinstance(error, (TimeoutError, asyncio.CancelledError))
                else NoticeKind.TURN_FAILED
            )
            if self.diagnostics:
                self.diagnostics.outcome(kind, error)
            notice = Notice.from_failure(
                kind,
                error,
                envelope_id=item.envelope.id,
                task_id=item.envelope.task_id,
                operation_id=item.envelope.operation_id,
            )
            if (
                kind == NoticeKind.TURN_INTERRUPTED
                and self.link.reply_required
                and self.link.wake is not None
            ):
                await self.link.interrupted(self.link.wake)
                pending = notice
            else:
                self.report(notice)
        else:
            # A cancellation during settlement cannot prove the turn was interrupted.
            outcome = Settlement.UNAVAILABLE
            wake = self.link.wake
            outcome = await self.link.complete(wake, self.report)
            if self.diagnostics:
                if outcome != Settlement.ACK:
                    self.diagnostics.outcome("unconfirmed")
                elif wake and self.link.owes_reply(wake):
                    self.diagnostics.outcome(NO_REPLY)
                else:
                    self.diagnostics.outcome("completed")
        finally:
            self.work = None
            self.link.withdraw(item)
            try:
                await self._finish(sandbox, pending)
            except UnresolvedAllocation:
                unresolved = True
                self.link.settle(Settlement.LEAVE_PENDING)
                raise
            finally:
                if self.diagnostics:
                    self.diagnostics.finish(unresolved)
                    self.diagnostics = None
                self.active = None
                self.link.wake = None
                self.proxy = None
                self.draining = None
            delivery.success = outcome == Settlement.ACK
            self.link.settle(outcome)
            self.link.turn_active = False
            self.link.notify()

    async def _finish(self, sandbox: Sandbox, pending: Notice | None) -> None:
        loop = asyncio.get_running_loop()
        deadline = (
            self.stop_by
            if self.stop_by is not None
            else min(loop.time(), self.deadline) + self.settings.shutdown_timeout
        )
        # Close the control socket before either network or journal drain can block.
        sandbox.interrupt()
        finishing = asyncio.create_task(
            finish_attempt(
                sandbox,
                deadline,
                self.grants,
                self.grant,
                self.proxy.close() if self.proxy else None,
            )
        )
        try:
            if self.draining is not None:
                await join_operation(self.draining)
            if pending is not None and self.link.wake is not None:
                self.report(
                    replace(pending, reply_owed=self.link.owes_reply(self.link.wake))
                )
        finally:
            await join_shutdown(finishing)

    async def _execute(
        self, sandbox: Sandbox, task: UUID, profile: str | None, delivery: DeliveryScope
    ) -> None:
        async with asyncio.timeout_at(self.deadline):
            if not self.live():
                raise TimeoutError
            deadline = datetime.now(UTC) + timedelta(
                seconds=self.deadline - asyncio.get_running_loop().time()
            )
            volume = expected = None
            if profile:
                if not self.grants:
                    raise GrantDenied("no grant policy")
                volume, expected = await self.grants.check_provider(sandbox, profile)
                if not self.live():
                    raise TimeoutError
            await self._listen_provider(sandbox)
            if self.diagnostics:
                self.diagnostics.phase = "allocation"
            await sandbox.allocate(volume)
            if profile and self.grants:
                self.grant = await self.grants.attach(
                    sandbox, task, profile, deadline, expected
                )
                if not self.live():
                    raise TimeoutError
            if self.diagnostics:
                self.diagnostics.phase = "bridge"
            await sandbox.prepare_bridge(self.deadline)
            if self.proxy is not None:
                self.placeholder = token_urlsafe(32)
                self.proxy.bind(self.placeholder)
            if self.grant and self.grants:
                await self.grants.ready(sandbox, self.grant, expected)
            # A cancelled session can still be draining a task journal write.
            if self.diagnostics:
                self.diagnostics.phase = "handoff"
            session = asyncio.create_task(self._handoff(sandbox, delivery))
            try:
                await asyncio.shield(session)
            except asyncio.CancelledError:
                session.cancel()
                self.draining = session
                raise
            if not self.live():
                raise TimeoutError

    async def _listen_provider(self, sandbox: Sandbox) -> None:
        if not isinstance(self.runtime, MicroVMRuntime) or self.runtime.keys is None:
            return
        job = Job(self.runtime.state, sandbox.allocation.attempt.hex)
        job.sockets.mkdir(mode=0o700, exist_ok=True)
        self.proxy = ProviderProxy(
            self.runtime.keys,
            observations=self.diagnostics.observations if self.diagnostics else None,
        )
        await self.proxy.listen_unix(job.provider)

    def _start(self, sandbox: Sandbox, wake: Received) -> bool:
        with message_context(wake) as delivery:
            start = Start(
                challenge=uuid4(),
                delivery=delivery,
                trace_id=wake.trace_id,
                payload=wake.payload,
                placeholder=self.placeholder,
            )
        if not self.live() or not sandbox.can_start():
            return False
        sandbox.start(start)
        return True

    async def _handoff(self, sandbox: Sandbox, delivery: DeliveryScope) -> None:
        left, right = socket.socketpair()
        with left, right:
            async with endpoint(left) as local, endpoint(right) as remote:
                wake = await self.link.claim(
                    lambda: self.live() and sandbox.can_start(),
                    wake=True,
                    handoff=Handoff(
                        self.grant,
                        lambda wake: self._start(sandbox, wake),
                    ),
                )
                if wake is None:
                    raise InterruptedError("handoff refused")
                delivery.attach()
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
        self.link.observe_wake(wake)
        async with asyncio.TaskGroup() as group:
            group.create_task(session.run())
            if self.diagnostics:
                self.diagnostics.phase = "exchange"
            await sandbox.exchange(peer, output)
            output.write_eof()
