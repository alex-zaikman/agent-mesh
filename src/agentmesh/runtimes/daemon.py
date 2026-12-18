"""Run turns in one owned daemon over a private control channel."""

from __future__ import annotations

import asyncio
import contextlib
import errno
import logging
import math
import socket
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum

from agentmesh.runtimes.channel import (
    Channel,
    ChannelError,
    Record,
    encode_wake,
)
from agentmesh.runtimes.errors import LaunchError, LifecycleError
from agentmesh.runtimes.launch import Child
from agentmesh.runtimes.lifecycle import join_operation, join_shutdown
from agentmesh.runtimes.runtime import Runtime

logger = logging.getLogger(__name__)

_CHILD_EXITED = "child exited"
_WAKE_REJECTED = "daemon is not accepting a turn"


class DaemonPhase(StrEnum):
    """The daemon operation underway when closure began."""

    NEW = "before startup"
    STARTUP = "startup"
    IDLE = "idle"
    WRITE = "write"
    ACCEPTANCE = "acceptance"
    COMPLETION = "completion"


@dataclass(frozen=True)
class DaemonClosure:
    """Why admission closed, with the exit status of the reaped child."""

    requested: bool
    phase: DaemonPhase
    reason: str
    status: int | None

    @property
    def interrupted(self) -> bool:
        """Return whether a wake may have reached the daemon without completion."""
        return self.phase in {
            DaemonPhase.WRITE,
            DaemonPhase.ACCEPTANCE,
            DaemonPhase.COMPLETION,
        }

    def __str__(self) -> str:
        status = "" if self.status is None else f", status {self.status}"
        outcome = "turn interrupted" if self.interrupted else "no turn interrupted"
        return f"{self.phase}: {self.reason}{status} ({outcome})"


class DaemonError(Exception):
    """The daemon closed during an operation."""

    def __init__(self, closure: DaemonClosure) -> None:
        self.closure = closure
        super().__init__(str(closure))


class DaemonInterrupted(DaemonError):
    """The daemon may have started the turn and completion is unknown."""


class DaemonRuntime(Runtime):
    """Start one daemon, then run one turn at a time until it closes."""

    def __init__(
        self,
        argv: Sequence[str],
        env: Mapping[str, str],
        stop_timeout: float,
        *,
        startup_timeout: float,
        wake_timeout: float,
    ) -> None:
        self._child = Child(argv, env, stop_timeout)
        _require_deadline("startup", startup_timeout)
        _require_deadline("wake", wake_timeout)
        self._startup_timeout = startup_timeout
        self._wake_timeout = wake_timeout
        self._phase = DaemonPhase.NEW
        self._turn = 0
        self._process: asyncio.subprocess.Process | None = None
        self._channel: Channel | None = None
        self._exit: asyncio.Task[int] | None = None
        self._active: asyncio.Task[None] | None = None
        self._shutdown: asyncio.Task[None] | None = None
        self._closure: DaemonClosure | None = None
        self._closing = asyncio.Event()

    async def start(self) -> None:
        """Launch once and wait for the daemon's ready reply."""
        if self._phase is not DaemonPhase.NEW or self._shutdown is not None:
            raise LifecycleError("daemon cannot start")
        self._phase = DaemonPhase.STARTUP
        await self._run(asyncio.create_task(self._start()))
        shutdown = self._shutdown_if_unavailable()
        if shutdown is not None:
            await self._finish_shutdown(shutdown)
            self._raise_closed()
        self._phase = DaemonPhase.IDLE

    async def wake(self, payload: str, *, receipt: asyncio.Event | None = None) -> None:
        """Await completion and optionally signal a fresh event upon acceptance.

        Watch the wake task alongside the receipt, which can remain unset on failure.
        """
        if (
            self._phase is not DaemonPhase.IDLE
            or self._active is not None
            or self._shutdown is not None
        ):
            raise LifecycleError(_WAKE_REJECTED)
        shutdown = self._shutdown_if_unavailable()
        if shutdown is not None:
            await self._finish_shutdown(shutdown)
            raise LifecycleError(_WAKE_REJECTED)
        if receipt is not None and receipt.is_set():
            raise ValueError("receipt must be unset")

        turn = self._turn + 1
        data = encode_wake(turn, payload)
        await self._run(asyncio.create_task(self._exchange(turn, data, receipt)))
        shutdown = self._shutdown_if_unavailable()
        if shutdown is not None:
            await self._finish_shutdown(shutdown)

    async def stop(self) -> None:
        """Close admission and wait for the shared shutdown."""
        await self._finish_shutdown(self._retire("stop requested", requested=True))

    async def wait_closed(self) -> DaemonClosure:
        """Observe closure after cleanup without affecting the daemon."""
        await self._closing.wait()
        await asyncio.shield(self._shutdown_task())
        return self._closure_reason()

    def _shutdown_task(self) -> asyncio.Task[None]:
        if self._shutdown is None:
            raise LifecycleError("daemon shutdown has not started")
        return self._shutdown

    def _closure_reason(self) -> DaemonClosure:
        if self._closure is None:
            raise LifecycleError("daemon has no closure reason")
        return self._closure

    @property
    def is_closing(self) -> bool:
        """Return whether the daemon has stopped admitting turns."""
        return self._closing.is_set()

    @property
    def _status(self) -> int | None:
        return None if self._process is None else self._process.returncode

    async def _start(self) -> None:
        async with asyncio.timeout(self._startup_timeout):
            endpoint, peer = socket.socketpair(socket.AF_UNIX)
            try:
                with peer:
                    # The host's default socket timeout must not affect child stdio.
                    peer.setblocking(True)
                    fd = peer.fileno()
                    try:
                        self._process = await self._child.spawn(fd, fd)
                    except ValueError:
                        raise LaunchError(errno.EINVAL) from None
                self._exit = asyncio.create_task(self._process.wait())
                self._exit.add_done_callback(self._child_exited)
                self._channel = await Channel.open(endpoint, self._input_received)
            finally:
                if self._channel is None:
                    endpoint.close()
            await self._channel.expect(Record.READY)

    async def _exchange(
        self, turn: int, data: bytes, receipt: asyncio.Event | None
    ) -> None:
        channel = self._channel
        if channel is None:
            raise LifecycleError(_WAKE_REJECTED)
        async with asyncio.timeout(self._wake_timeout):
            if self._status is not None:
                raise ChannelError(_CHILD_EXITED)
            fault = channel.input_fault()
            if fault is not None:
                raise ChannelError(fault)
            self._phase = DaemonPhase.WRITE
            self._turn = turn
            await channel.send(data)
            self._phase = DaemonPhase.ACCEPTANCE
            await channel.expect(Record.ACCEPTED, turn)
            if receipt is not None:
                receipt.set()
            self._phase = DaemonPhase.COMPLETION
            await channel.expect(Record.DONE, turn)
            self._phase = DaemonPhase.IDLE

    def _child_exited(self, _: asyncio.Task[int]) -> None:
        # Cancel blocked I/O even if another process still has the peer socket.
        # A completed exchange is idle even if its caller has yet to resume.
        if (
            self._phase is DaemonPhase.IDLE
            or self._active is None
            or not self._active.done()
        ):
            self._retire(_CHILD_EXITED)

    def _input_received(self) -> None:
        # Only startup and an active wake have pending replies.
        if self._phase is DaemonPhase.IDLE:
            self._shutdown_if_unavailable()

    def _shutdown_if_unavailable(self) -> asyncio.Task[None] | None:
        if self._shutdown is not None:
            return self._shutdown
        if self._status is not None:
            return self._retire(_CHILD_EXITED)
        channel = self._channel
        if channel is not None:
            fault = channel.input_fault()
            if fault is not None:
                return self._retire(fault)
        return None

    async def _run(self, operation: asyncio.Task[None]) -> None:
        self._active = operation
        try:
            await asyncio.wait((operation,))
            if not operation.cancelled():
                operation.result()
        except asyncio.CancelledError as error:
            if self._phase is DaemonPhase.IDLE and self._shutdown is None:
                operation.cancel()
                await join_operation(operation)
                self._shutdown_if_unavailable()
            else:
                self._retire("caller cancelled")
            if self._shutdown is not None:
                with contextlib.suppress(asyncio.CancelledError):
                    await join_shutdown(self._shutdown)
                error.add_note(str(self._closure))
            raise
        except LaunchError:
            await self._finish_shutdown(self._retire("launch failed"))
            raise
        except (TimeoutError, ChannelError, OSError, ValueError) as error:
            reason = _failure_reason(error)
            await self._finish_shutdown(self._retire(reason))
            self._raise_closed()
        finally:
            self._active = None
        if operation.cancelled():
            await self._finish_shutdown(self._shutdown_task())
            self._raise_closed()

    async def _finish_shutdown(self, shutdown: asyncio.Task[None]) -> None:
        try:
            await join_shutdown(shutdown)
        except asyncio.CancelledError as error:
            error.add_note(str(self._closure))
            raise

    def _retire(self, reason: str, *, requested: bool = False) -> asyncio.Task[None]:
        if self._shutdown is None:
            self._closure = DaemonClosure(requested, self._phase, reason, self._status)
            operation = self._active
            if operation is not None and not operation.done():
                operation.cancel()
            self._shutdown = asyncio.create_task(self._close(operation))
            self._closing.set()
        return self._shutdown

    def _raise_closed(self) -> None:
        closure = self._closure_reason()
        if closure.interrupted:
            raise DaemonInterrupted(closure) from None
        if closure.requested:
            raise LifecycleError(str(closure)) from None
        raise DaemonError(closure) from None

    async def _close(self, operation: asyncio.Task[None] | None) -> None:
        if operation is not None:
            await join_operation(operation)
        try:
            if self._channel is not None:
                await self._channel.close()
        finally:
            if self._process is not None:
                await self._child.stop(self._process)
            if self._exit is not None:
                await self._exit
        self._closure = replace(self._closure_reason(), status=self._status)
        if not self._closure.requested:
            logger.warning("daemon closed during %s", self._closure)


def _require_deadline(name: str, timeout: float) -> None:
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"{name} timeout must be finite and positive")


def _failure_reason(error: Exception) -> str:
    if isinstance(error, TimeoutError):
        return "deadline expired"
    if isinstance(error, ChannelError):
        return str(error)
    return "control channel failed"
