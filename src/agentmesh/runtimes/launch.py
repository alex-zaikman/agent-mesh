"""Shared launch configuration and process operations for local runtimes."""

from __future__ import annotations

import asyncio
import errno
import logging
import math
from collections.abc import Mapping, Sequence
from functools import partial
from pathlib import Path

from agentmesh.contract.trace import CORRELATION_ENV, DELIVERY_ENV
from agentmesh.logs.context import current_correlation_id, current_delivery
from agentmesh.proc.child import spawn, stop
from agentmesh.runtimes.errors import LaunchError

logger = logging.getLogger(__name__)


class Child:
    """Launch with an explicit environment and stop with a bounded grace period."""

    def __init__(
        self,
        argv: Sequence[str],
        env: Mapping[str, str],
        stop_timeout: float,
        *,
        cwd: Path | None = None,
        group: bool = False,
    ) -> None:
        if not argv or not Path(argv[0]).is_absolute():
            raise ValueError("argv must start with an absolute executable path")
        if not math.isfinite(stop_timeout) or stop_timeout < 0:
            raise ValueError("stop timeout must be a finite, nonnegative number")
        self._group = group
        self._cwd = cwd
        self._argv = tuple(argv)
        self._env = dict(env)
        self._stop_timeout = stop_timeout

    async def spawn(
        self, stdin: int, stdout: int, *, one_shot: bool = False
    ) -> asyncio.subprocess.Process:
        """Launch a child using caller-owned stdio."""
        env = self._env.copy()
        env.pop(CORRELATION_ENV, None)
        env.pop(DELIVERY_ENV, None)
        if one_shot and (delivery := current_delivery()) is not None:
            env[DELIVERY_ENV] = delivery.model_dump_json()
        correlation_id = current_correlation_id() if one_shot else None
        if correlation_id is not None:
            env[CORRELATION_ENV] = str(correlation_id)
        try:
            return await spawn(
                self._argv,
                stdin=stdin,
                stdout=stdout,
                stderr=asyncio.subprocess.DEVNULL,
                env=env,
                cwd=self._cwd,
                group=self._group,
            )
        except OSError as error:
            number = error_number(error)
            logger.warning("cannot start the child: errno %s", number)
            raise LaunchError(number) from None

    async def stop(self, process: asyncio.subprocess.Process) -> None:
        """Stop and reap a child started with this configuration."""
        await stop(
            process,
            self._stop_timeout,
            partial(_ignored_stop, process, self._stop_timeout),
            group=self._group,
        )


def error_number(error: OSError) -> int:
    if error.errno is not None:
        return error.errno
    # A peer that closes the write end is reported with no errno:
    # BrokenPipeError(), or ConnectionResetError("Connection lost") from drain.
    if isinstance(error, (BrokenPipeError, ConnectionResetError)):
        return errno.EPIPE
    return 0


def _ignored_stop(process: asyncio.subprocess.Process, timeout: float) -> None:
    logger.warning(
        "child %s ignored the stop signal for %s s; killing it",
        process.pid,
        timeout,
    )
