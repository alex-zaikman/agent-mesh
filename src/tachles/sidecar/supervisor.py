"""Coordinate runtime generations and explicit retries for one sidecar."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from uuid import UUID

from opentelemetry import trace

from tachles.runtimes.errors import LifecycleError
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.generation import Generation, RuntimeFactory
from tachles.sidecar.link import AgentLink
from tachles.sidecar.notices import Notice, NoticeKind
from tachles.telemetry import context as ot
from tachles.telemetry import instruments, names

logger = logging.getLogger(__name__)


class Supervisor:
    """Run generations in sequence and pause when a replacement fails."""

    def __init__(
        self,
        factory: RuntimeFactory,
        observer: Callable[[Notice], None] | None,
        stopped: asyncio.Event,
        on_replacement: Callable[[], None] | None = None,
    ) -> None:
        self._factory = factory
        self._observer = observer
        self._stopped = stopped
        self.disconnected = False
        self.shutdown_deadline: float | None = None
        self._on_replacement = on_replacement
        self._generation: Generation | None = Generation(stopped, self.report)
        self._retry = asyncio.Event()

    @property
    def stopping(self) -> bool:
        """Report whether the service has closed admission."""
        return self._stopped.is_set()

    async def wait_stopping(self) -> None:
        """Wait until the service begins shutdown."""
        await self._stopped.wait()

    @property
    def active_turn_id(self) -> UUID | None:
        if self._generation and self._generation.dedicated:
            return self._generation.dedicated.attempt
        return None

    async def cancel_turn(self, attempt: UUID) -> bool:
        if not self._generation:
            return False
        return await self._generation.cancel_turn(attempt)

    def retry_runtime(self) -> bool:
        """Reserve one new attempt while paused."""
        if self._stopped.is_set() or self._generation is not None:
            return False
        self._generation = Generation(self._stopped, self.report)
        self._retry.set()
        return True

    def report(self, notice: Notice) -> None:
        """Notify the trusted observer without letting it break dispatch."""
        instruments.counter(names.NOTICES).add(1, {names.NOTICE: notice.kind})
        if notice.kind in (NoticeKind.TURN_INTERRUPTED, NoticeKind.TURN_FAILED):
            ot.error(notice.kind)
        trace.get_current_span().add_event(names.NOTICES, {names.NOTICE: notice.kind})
        if self._observer is None:
            logger.warning("Sidecar notice %s", notice)
            return
        try:
            self._observer(notice)
        except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 - caller callback
            logger.warning("Sidecar notice callback failed: %s", type(error).__name__)

    def accepts_sessions(self) -> bool:
        """Ask the current generation whether it admits new bridge sessions."""
        return self._generation is not None and self._generation.accepts_sessions()

    def can_dispatch(self) -> bool:
        """Ask the current generation whether it admits delivery."""
        return self._generation is not None and self._generation.can_dispatch()

    def stop(self, owner: asyncio.Task[None], link: AgentLink) -> None:
        """Unblock the owner wherever it is waiting."""
        if self._generation and self._generation.dedicated:
            self._generation.dedicated.interrupt(self.shutdown_deadline)
        if self._generation is not None and self._generation.entering:
            owner.cancel()
        self._retry.set()
        link.changed.set()

    @property
    def stalled(self) -> bool:
        """Report an expired deadline on the current generation."""
        return self._generation is not None and self._generation.stalled

    async def stop_runtime(self) -> None:
        """Stop an owned runtime independently if its factory exit stalls."""
        if self._generation is not None and self._generation.runtime is not None:
            await self._generation.runtime.stop()

    async def _run(
        self,
        path: Path,
        link: AgentLink,
        ready: asyncio.Future[None],
        close_sessions: Callable[[], Awaitable[None]],
        settings: SidecarSettings,
    ) -> None:
        """Start a successor only after the previous generation has settled."""
        while not self._stopped.is_set():
            if self._generation is None:
                raise LifecycleError("supervisor has no active generation")
            failure = await self._generation.run(
                self._factory, path, link, ready, close_sessions, settings
            )
            if self._stopped.is_set():
                return
            if failure is None:
                if self._on_replacement is not None:
                    self._on_replacement()
                self._generation = Generation(self._stopped, self.report)
                continue
            if not ready.done():
                raise failure

            # Release the failed generation before notifying a caller that may retry.
            self._generation = None
            self.report(Notice.from_failure(NoticeKind.REPLACEMENT_FAILED, failure))
            await self._retry.wait()
            self._retry.clear()

    async def run(
        self,
        path: Path,
        link: AgentLink,
        ready: asyncio.Future[None],
        close_sessions: Callable[[], Awaitable[None]],
        settings: SidecarSettings,
    ) -> None:
        """Run the generation loop and settle any reserved replacement on stop."""
        try:
            await self._run(path, link, ready, close_sessions, settings)
        finally:
            if (
                ready.done()
                and self._generation is not None
                and not self._generation.promoted
            ):
                self.report(Notice(NoticeKind.REPLACEMENT_CANCELLED))
