"""One child process per turn, with an explicit environment."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping, Sequence

from agentmesh.runtimes.errors import ExitError, InputError
from agentmesh.runtimes.launch import Child, error_number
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
        self._child = Child(argv, env, stop_timeout)
        super().__init__(self._run)

    async def _run(self, payload: str) -> None:
        process = await self._child.spawn(
            asyncio.subprocess.PIPE, asyncio.subprocess.DEVNULL, one_shot=True
        )
        try:
            await _write(process, payload)
            code = await process.wait()
        except OSError as error:
            number = error_number(error)
            logger.warning("cannot write the turn input: errno %s", number)
            await self._child.stop(process)
            raise InputError(number) from None
        except asyncio.CancelledError:
            await self._child.stop(process)
            raise
        if code != 0:
            logger.warning("child exited with status %s", code)
            raise ExitError(code)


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
