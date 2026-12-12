"""Arbitrate bridge delivery and own runtime generations for one agent."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from uuid import UUID

from agentmesh.contract.envelope import Envelope
from agentmesh.runtimes.daemon import (
    DaemonClosure,
    DaemonError,
    DaemonInterrupted,
    DaemonRuntime,
)
from agentmesh.runtimes.errors import LifecycleError
from agentmesh.runtimes.runtime import Runtime
from agentmesh.sidecar.link import AgentLink

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class StartedRuntime:
    """A ready runtime and the harness's context restoration outcome."""

    runtime: Runtime
    context_lost: bool = False


# The factory owns partial startup on cancellation and runtime stop on exit.
type RuntimeFactory = Callable[[Path], AbstractAsyncContextManager[StartedRuntime]]


class NoticeKind(StrEnum):
    """Outcomes reported to the trusted service caller."""

    OVERFLOW = "overflow"
    TURN_FAILED = "turn_failed"
    TURN_INTERRUPTED = "turn_interrupted"
    REPLACEMENT_FAILED = "replacement_failed"
    CONTEXT_LOST = "context_lost"


@dataclass(frozen=True)
class Notice:
    """Report an outcome without including payloads or launch arguments."""

    kind: NoticeKind
    envelope_id: UUID | None = None
    accepted: bool | None = None
    reason: str | None = None
    status: int | None = None


class Phase(StrEnum):
    """Admission state of the current runtime generation."""

    STARTING = "starting"
    READY = "ready"
    RETIRING = "retiring"
    PAUSED = "paused"


class Supervisor:
    """Own one live runtime and let the trusted caller retry a failed launch."""

    def __init__(
        self,
        factory: RuntimeFactory,
        observer: Callable[[Notice], None] | None,
        stopped: asyncio.Event,
    ) -> None:
        self._factory = factory
        self._observer = observer
        self._stopped = stopped
        self._phase = Phase.STARTING
        self._retry = asyncio.Event()
        self._entering = False
        self._runtime: Runtime | None = None
        self._turn: asyncio.Task[None] | None = None

    def retry_runtime(self) -> bool:
        """Reserve one new attempt after a replacement failed."""
        if self._stopped.is_set() or self._phase is not Phase.PAUSED:
            return False
        self._phase = Phase.STARTING
        self._retry.set()
        return True

    def report(self, notice: Notice) -> None:
        """Notify the trusted observer without letting it break dispatch."""
        if self._observer is None:
            logger.warning("Sidecar notice %s", notice)
            return
        try:
            self._observer(notice)
        except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 - caller callback
            logger.warning("Sidecar notice callback failed: %s", type(error).__name__)

    def accepts_sessions(self) -> bool:
        """Accept connections for a candidate or ready runtime."""
        if self._phase is Phase.STARTING:
            return not self._stopped.is_set()
        return self.can_dispatch()

    def can_dispatch(self) -> bool:
        """Allow a bridge or wake to take a head only while ready."""
        return (
            not self._stopped.is_set()
            and self._phase is Phase.READY
            and not (
                isinstance(self._runtime, DaemonRuntime) and self._runtime.is_closing
            )
        )

    def stop(self, owner: asyncio.Task[None], link: AgentLink) -> None:
        """Cancel factory entry or wake up the generation owner for teardown."""
        if self._entering:
            owner.cancel()
        self._retry.set()
        link.changed.set()

    async def run(
        self,
        path: Path,
        link: AgentLink,
        ready: asyncio.Future[None],
        close_sessions: Callable[[], Awaitable[None]],
    ) -> None:
        """Run replacement attempts in sequence until the service stops."""
        while not self._stopped.is_set():
            failure = await self._generation(path, link, ready, close_sessions)
            if self._stopped.is_set():
                return
            if failure is None:
                self._phase = Phase.STARTING
                continue
            if not ready.done():
                raise failure

            self._phase = Phase.PAUSED
            self._report_failure(NoticeKind.REPLACEMENT_FAILED, failure)
            await self._retry.wait()
            self._retry.clear()

    async def _generation(
        self,
        path: Path,
        link: AgentLink,
        ready: asyncio.Future[None],
        close_sessions: Callable[[], Awaitable[None]],
    ) -> BaseException | None:
        closed: asyncio.Task[DaemonClosure] | None = None
        try:
            async with AsyncExitStack() as lifetime:
                try:
                    started = await self._enter(path, lifetime)
                    if isinstance(started, BaseException):
                        return started
                    if self._stopped.is_set():
                        return None
                    runtime = started.runtime
                    if isinstance(runtime, DaemonRuntime):
                        closed = asyncio.create_task(runtime.wait_closed())
                        closed.add_done_callback(lambda _: link.changed.set())
                        if runtime.is_closing:
                            # Close admission while the exit reason is still pending.
                            self._phase = Phase.RETIRING
                            return DaemonError(await closed)

                    self._promote(started, ready, link)
                    await self._dispatch(link, runtime)
                finally:
                    self._phase = Phase.RETIRING
                    await close_sessions()
        finally:
            try:
                if self._turn is not None:
                    await self._turn
            finally:
                self._turn = None
                self._runtime = None
                if closed is not None:
                    await closed
        return None

    async def _enter(
        self, path: Path, lifetime: AsyncExitStack
    ) -> StartedRuntime | BaseException:
        self._entering = True
        try:
            return await lifetime.enter_async_context(self._factory(path))
        except asyncio.CancelledError as error:
            if self._stopped.is_set():
                raise
            return error
        except Exception as error:  # noqa: BLE001 - factory belongs to the caller
            return error
        finally:
            self._entering = False

    def _promote(
        self, started: StartedRuntime, ready: asyncio.Future[None], link: AgentLink
    ) -> None:
        self._runtime = started.runtime
        self._phase = Phase.READY
        if started.context_lost:
            self.report(Notice(NoticeKind.CONTEXT_LOST))
        if not ready.done():
            ready.set_result(None)
        link.notify()

    async def _dispatch(self, link: AgentLink, runtime: Runtime) -> None:
        while self.can_dispatch():
            link.changed.clear()
            if self._turn is not None and self._turn.done():
                # Consume child cancellation independently of service cancellation.
                if not self._turn.cancelled():
                    self._turn.result()
                self._turn = None
            if self._turn is None and link.inbox is not None and not link.has_waiter():
                envelope = link.claim()
                self._turn = asyncio.create_task(self._wake(runtime, envelope))
                self._turn.add_done_callback(lambda _: link.changed.set())
            await link.changed.wait()

    async def _wake(self, runtime: Runtime, envelope: Envelope) -> None:
        receipt: asyncio.Event | None = None
        try:
            if not self.can_dispatch():
                if not self._stopped.is_set():
                    self.report(
                        Notice(
                            NoticeKind.TURN_FAILED,
                            envelope.id,
                            False,
                            "daemon closed before wake",
                        )
                    )
                return
            if isinstance(runtime, DaemonRuntime):
                receipt = asyncio.Event()
                await runtime.wake(envelope.payload, receipt=receipt)
            else:
                await runtime.wake(envelope.payload)
        except asyncio.CancelledError as error:
            self._report_failure(NoticeKind.TURN_FAILED, error, envelope, receipt)
        except Exception as error:  # noqa: BLE001 - a failed turn must release its slot
            kind = NoticeKind.TURN_FAILED
            if isinstance(error, DaemonInterrupted):
                kind = NoticeKind.TURN_INTERRUPTED
            if isinstance(runtime, DaemonRuntime) and isinstance(
                error, (DaemonError, LifecycleError)
            ):
                self._phase = Phase.RETIRING
            self._report_failure(kind, error, envelope, receipt)

    def _report_failure(
        self,
        kind: NoticeKind,
        error: BaseException,
        envelope: Envelope | None = None,
        receipt: asyncio.Event | None = None,
    ) -> None:
        closure = error.closure if isinstance(error, DaemonError) else None
        self.report(
            Notice(
                kind,
                envelope_id=envelope.id if envelope is not None else None,
                accepted=receipt.is_set() if receipt is not None else None,
                reason=closure.reason if closure is not None else type(error).__name__,
                status=closure.status if closure is not None else None,
            )
        )
