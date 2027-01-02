"""Keep one safe summary on the dedicated delivery span."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from uuid import UUID

from opentelemetry.trace import Span

from tachles.contract.relay import RelayExit
from tachles.credentials.observations import Observations
from tachles.runtimes.sandbox import RelayFailure
from tachles.telemetry import instruments, names


class Diagnostics:
    def __init__(self, span: Span, attempt: UUID, agent: str) -> None:
        self.span = span
        self.agent = agent
        self.phase = "provider_setup"
        self.observations: Observations | None = None
        with suppress(Exception):
            span.set_attribute(names.TURN, str(attempt))
            if span.is_recording() or instruments.installed_meter() is not None:
                self.observations = Observations()

    def outcome(self, outcome: str, error: BaseException | None = None) -> None:
        with suppress(Exception):
            self.span.set_attributes(
                {names.GUEST_OUTCOME: outcome, names.PHASE: self.phase}
            )
            if error is not None:
                self.span.set_attribute(names.GUEST_REASON, reason(error))

    def finish(self, unresolved: bool) -> None:
        with suppress(Exception):
            if unresolved:
                self.span.set_attribute(names.UNRESOLVED, True)
            if self.observations:
                self.observations.export(self.span, self.agent)


def reason(error: BaseException) -> str:
    if isinstance(error, RelayFailure) and error.status in RelayExit:
        return RelayExit(error.status).name.lower()
    if isinstance(error, TimeoutError):
        return "timeout"
    if isinstance(error, asyncio.CancelledError):
        return "cancelled"
    return "unknown"
