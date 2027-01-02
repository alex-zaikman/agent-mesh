"""Own one runtime attempt and arbitrate its wake turns."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from dataclasses import dataclass
from enum import StrEnum
from functools import partial
from pathlib import Path
from uuid import UUID

from tachles.contract.protocol import Received
from tachles.logs.context import message_context
from tachles.runtimes.daemon import (
    DaemonClosure,
    DaemonError,
    DaemonInterrupted,
    DaemonRuntime,
)
from tachles.runtimes.errors import LifecycleError
from tachles.runtimes.runtime import Runtime
from tachles.runtimes.sandbox import SandboxFactory
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.grants import ProfiledFactory
from tachles.sidecar.link import AgentLink, Settlement
from tachles.sidecar.notices import Notice, NoticeKind
from tachles.sidecar.processing import DeliveryScope
from tachles.sidecar.sandbox import DedicatedTurns, recover


@dataclass(frozen=True)
class StartedRuntime:
    """A ready runtime and the harness's context restoration outcome."""

    runtime: Runtime
    context_lost: bool = False


# The factory owns partial startup on cancellation and runtime stop on exit.
type LocalFactory = Callable[[Path], AbstractAsyncContextManager[StartedRuntime]]
type RuntimeFactory = LocalFactory | SandboxFactory


class Phase(StrEnum):
    """Admission state of one runtime attempt."""

    STARTING = "starting"
    READY = "ready"
    RETIRING = "retiring"


class Generation:
    """Own startup, dispatch, and retirement for one runtime."""

    def __init__(
        self, stopped: asyncio.Event, report: Callable[[Notice], None]
    ) -> None:
        self._stopped = stopped
        self._report = report
        self.promoted = False
        self.stalled = False
        self.runtime: Runtime | None = None
        self._phase = Phase.STARTING
        self.entering = False
        self._daemon: DaemonRuntime | None = None
        self._closed: asyncio.Task[DaemonClosure] | None = None
        self._turn: asyncio.Task[None] | None = None
        self.dedicated: DedicatedTurns | None = None

    async def cancel_turn(self, attempt: UUID) -> bool:
        turn = self._turn
        if (
            not turn
            or not self.dedicated
            or self.dedicated.attempt != attempt
            or not self.dedicated.interrupt()
        ):
            return False
        await asyncio.shield(turn)
        return True

    def accepts_sessions(self) -> bool:
        """Admit bridge connections during startup or while ready."""
        if self._phase is Phase.STARTING:
            return not self._stopped.is_set()
        return self.can_dispatch()

    def can_dispatch(self) -> bool:
        """Admit delivery while ready and before retirement begins."""
        return (
            not self._stopped.is_set()
            and self._phase is Phase.READY
            and not (self._daemon is not None and self._daemon.is_closing)
        )

    async def run(
        self,
        factory: RuntimeFactory,
        path: Path,
        link: AgentLink,
        ready: asyncio.Future[None],
        close_sessions: Callable[[], Awaitable[None]],
        settings: SidecarSettings,
    ) -> BaseException | None:
        """Run one attempt, returning only failures that occur before promotion."""
        if isinstance(factory, SandboxFactory):
            async with AsyncExitStack() as stack:
                grants = None
                if isinstance(factory, ProfiledFactory):
                    runtime, grants = await stack.enter_async_context(
                        factory.managed(link.name)
                    )
                else:
                    runtime = await stack.enter_async_context(factory.open(link.name))
                await recover(runtime, settings.shutdown_timeout, grants)
                if self._stopped.is_set():
                    return None
                self.dedicated = DedicatedTurns(
                    runtime, link, settings, self.can_dispatch, self._report, grants
                )
                self._promote(ready, link)
                try:
                    await self._dispatch(link, self.dedicated.run)
                finally:
                    self._phase = Phase.RETIRING
                    self.dedicated.interrupt()
                    await self._join()
                    link.retire()
            return None
        retirement: asyncio.TimerHandle | None = None
        try:
            async with AsyncExitStack() as lifetime:
                try:
                    loop = asyncio.get_running_loop()
                    stall = loop.call_later(
                        settings.startup_timeout + settings.shutdown_timeout,
                        self._stop_stalled,
                        link,
                    )
                    try:
                        started = await self._enter(
                            factory, path, lifetime, settings.startup_timeout
                        )
                    finally:
                        stall.cancel()
                    if isinstance(started, BaseException):
                        return started
                    if self._stopped.is_set():
                        return None
                    return await self._serve(started, link, ready, settings)
                finally:
                    self._phase = Phase.RETIRING
                    link.retire()
                    retirement = asyncio.get_running_loop().call_later(
                        settings.shutdown_timeout, self._stop_stalled, link
                    )
                    await close_sessions()
        finally:
            # Factory exit stops the runtime so an active wake can settle.
            try:
                await self._join()
            finally:
                if retirement is not None:
                    retirement.cancel()

    async def _enter(
        self,
        factory: LocalFactory,
        path: Path,
        lifetime: AsyncExitStack,
        timeout: float,
    ) -> StartedRuntime | BaseException:
        self.entering = True
        try:
            async with asyncio.timeout(timeout) as deadline:
                started = await lifetime.enter_async_context(factory(path))
                self.runtime = started.runtime
            if deadline.expired():
                return TimeoutError("runtime startup timed out")
            return started
        except (Exception, asyncio.CancelledError) as error:
            if self._stopped.is_set() and isinstance(error, asyncio.CancelledError):
                raise
            return error
        finally:
            self.entering = False

    async def _serve(
        self,
        started: StartedRuntime,
        link: AgentLink,
        ready: asyncio.Future[None],
        settings: SidecarSettings,
    ) -> DaemonError | None:
        runtime = started.runtime
        if isinstance(runtime, DaemonRuntime):
            self._daemon = runtime
            self._closed = asyncio.create_task(runtime.wait_closed())
            self._closed.add_done_callback(lambda _: link.changed.set())
            if runtime.is_closing:
                # Stop accepting sessions before waiting for the exit reason.
                self._phase = Phase.RETIRING
                return DaemonError(await self._closed)

        if started.context_lost:
            self._report(Notice(NoticeKind.CONTEXT_LOST))
        self._promote(ready, link)
        await self._dispatch(link, partial(self._wake, runtime, link, settings))
        return None

    def _promote(self, ready: asyncio.Future[None], link: AgentLink) -> None:
        self.promoted = True
        self._phase = Phase.READY
        if not ready.done():
            ready.set_result(None)
        else:
            self._report(Notice(NoticeKind.REPLACEMENT_READY))
        link.notify()

    async def _join(self) -> None:
        try:
            if self._turn is not None:
                await self._turn
        finally:
            self._turn = None
            self._daemon = None
            closed, self._closed = self._closed, None
            if closed is not None:
                await closed

    async def _dispatch(
        self, link: AgentLink, wake: Callable[[], Coroutine[object, object, None]]
    ) -> None:
        while self.can_dispatch():
            link.changed.clear()
            if self._turn is not None and self._turn.done():
                # Consume child cancellation independently of service cancellation.
                if not self._turn.cancelled():
                    self._turn.result()
                self._turn = None
            if self._turn is None and link.inbox is not None and not link.has_waiter():
                self._turn = asyncio.create_task(wake())
                self._turn.add_done_callback(lambda _: link.changed.set())
            await link.changed.wait()

    def _stop_stalled(self, link: AgentLink) -> None:
        self.stalled = True
        self._stopped.set()
        link.changed.set()

    async def _wake(
        self,
        runtime: Runtime,
        link: AgentLink,
        settings: SidecarSettings,
    ) -> None:
        item = link.inbox
        if item is None:
            return
        with DeliveryScope(link.generation) as delivery:
            envelope = await link.claim(
                lambda: self.can_dispatch() and not link.has_waiter(), wake=True
            )
            if envelope is None:
                return
            delivery.begin(item)
            delivery.attach()
            link.wake = envelope
            link.turn_active = True
            loop = asyncio.get_running_loop()
            if link.authority:
                link.authority.wake = envelope
                link.authority.deadline = loop.time() + settings.turn_timeout
            stall = loop.call_later(
                settings.turn_timeout + settings.shutdown_timeout,
                self._stop_stalled,
                link,
            )
            try:
                with message_context(envelope):
                    link.observe_wake(envelope)
                    success = await self._wake_scoped(
                        runtime, envelope, settings.turn_timeout, link
                    )
                    if success:
                        decision = await link.complete(envelope, self._report)
                        delivery.success = decision == Settlement.ACK
                    else:
                        link.settle(Settlement.RETRY)
            finally:
                if link.authority:
                    if link.authority.after_wake:
                        self._report(link.authority.after_wake)
                        link.authority.after_wake = None
                    link.authority.wake = None
                    link.authority.deadline = None
                link.wake = None
                link.turn_active = False
                link.notify()
                stall.cancel()

    async def _wake_scoped(
        self, runtime: Runtime, envelope: Received, timeout: float, link: AgentLink
    ) -> bool:
        operation = envelope.operation_id if link.reply_required else None
        if not self.can_dispatch():
            if not self._stopped.is_set():
                self._report(
                    Notice(
                        NoticeKind.TURN_FAILED,
                        envelope.id,
                        False,
                        "daemon closed before wake",
                        task_id=envelope.task_id,
                        operation_id=operation,
                    )
                )
            return False

        daemon = self._daemon
        receipt = asyncio.Event() if daemon is not None else None
        try:
            end = asyncio.get_running_loop().time() + timeout
            async with asyncio.timeout_at(end) as deadline:
                if daemon is None:
                    await runtime.wake(envelope.payload)
                else:
                    await daemon.wake(envelope.payload, receipt=receipt)
            if deadline.expired() or asyncio.get_running_loop().time() >= end:
                raise TimeoutError("runtime turn timed out")
            return True
        except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 - settle the turn
            if daemon is not None and isinstance(error, (DaemonError, LifecycleError)):
                self._phase = Phase.RETIRING
            kind = (
                NoticeKind.TURN_INTERRUPTED
                if isinstance(error, (DaemonInterrupted, TimeoutError))
                else NoticeKind.TURN_FAILED
            )
            turn = asyncio.current_task()
            if kind == NoticeKind.TURN_INTERRUPTED:
                await link.interrupted(envelope)
            elif daemon is None and turn and not turn.cancelling():
                await link.failed(envelope)
            self._report(
                Notice.from_failure(
                    kind,
                    error,
                    envelope_id=envelope.id,
                    task_id=envelope.task_id,
                    operation_id=operation,
                    accepted=receipt.is_set() if receipt is not None else None,
                )
            )
            return False
