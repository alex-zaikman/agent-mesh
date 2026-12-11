"""One child process per turn, with an explicit environment."""

from __future__ import annotations

import asyncio
import errno
import logging
import math
from collections.abc import Mapping, Sequence
from functools import partial
from pathlib import Path

from agentmesh.proc.child import spawn, stop
from agentmesh.runtimes.errors import ExitError, InputError, LaunchError
from agentmesh.runtimes.lifecycle import Lifecycle

logger = logging.getLogger(__name__)


class SubprocessRuntime(Lifecycle):
    """Wake by running `argv` once and writing the payload to its stdin."""

    def __init__(
        self,
        argv: Sequence[str],
        env: Mapping[str, str],
        stop_timeout: float,
    ) -> None:
        if not argv or not Path(argv[0]).is_absolute():
            raise ValueError("argv must start with an absolute executable path")
        if not math.isfinite(stop_timeout) or stop_timeout < 0:
            raise ValueError("stop timeout must be a finite, nonnegative number")
        self._argv = tuple(argv)
        self._env = dict(env)
        self._stop_timeout = stop_timeout
        super().__init__(self._run)

    async def _run(self, payload: str) -> None:
        try:
            process = await spawn(
                self._argv,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                env=self._env,
            )
        except OSError as error:
            number = _errno(error)
            logger.warning("cannot start the child: errno %s", number)
            raise LaunchError(number) from None
        try:
            await _write(process, payload)
            code = await process.wait()
        except OSError as error:
            number = _errno(error)
            logger.warning("cannot write the turn input: errno %s", number)
            await _halt(process, self._stop_timeout)
            raise InputError(number) from None
        except asyncio.CancelledError:
            await _halt(process, self._stop_timeout)
            raise
        if code != 0:
            logger.warning("child exited with status %s", code)
            raise ExitError(code)


def _errno(error: OSError) -> int:
    if error.errno is not None:
        return error.errno
    # A peer that closes the write end is reported with no errno:
    # BrokenPipeError(), or ConnectionResetError("Connection lost") from drain.
    if isinstance(error, (BrokenPipeError, ConnectionResetError)):
        return errno.EPIPE
    return 0


async def _write(process: asyncio.subprocess.Process, payload: str) -> None:
    stdin = process.stdin
    if stdin is None:
        raise RuntimeError("child stdin is not a pipe")
    try:
        stdin.write(payload.encode())
        await stdin.drain()
    finally:
        if not stdin.is_closing():
            stdin.close()
    await stdin.wait_closed()


async def _halt(process: asyncio.subprocess.Process, timeout: float) -> None:
    await stop(process, timeout, partial(_ignored_stop, process, timeout))


def _ignored_stop(process: asyncio.subprocess.Process, timeout: float) -> None:
    logger.warning(
        "child %s ignored the stop signal for %s s; killing it",
        process.pid,
        timeout,
    )
