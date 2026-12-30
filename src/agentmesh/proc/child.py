"""Launch, stop, and reap one direct child.

The caller owns the stdio it passes and the environment, including an empty
mapping. By default a child stays in the caller's process group.
"""

from __future__ import annotations

import asyncio
import os
import signal
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from pathlib import Path


async def spawn(
    argv: Sequence[str],
    *,
    stdin: int | None = None,
    stdout: int | None = None,
    stderr: int | None = None,
    env: Mapping[str, str] | None = None,
    cwd: Path | None = None,
    group: bool = False,
    pass_fds: tuple[int, ...] = (),
    handoff: Callable[[], Awaitable[None]] | None = None,
) -> asyncio.subprocess.Process:
    """Start `argv` and return the child.

    `env` of `None` inherits the caller's environment. Any other mapping,
    including an empty one, is the child's whole environment. `handoff` runs
    after the child exists and before the caller receives it. Cancelling
    during launch or `handoff` reaps the child before the error propagates.
    """
    # Snapshot so a caller can reuse its lists after this returns the task.
    command = tuple(argv)
    child_env = None if env is None else dict(env)
    launch = asyncio.ensure_future(
        _launch(
            command,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
            env=child_env,
            cwd=cwd,
            group=group,
            pass_fds=pass_fds,
        )
    )
    process: asyncio.subprocess.Process | None = None
    try:
        process = await asyncio.shield(launch)
        if handoff is not None:
            await handoff()
        delivered = process
        process = None
        return delivered
    except BaseException:
        await _cleanup(launch, process, group)
        raise


async def stop(
    process: asyncio.subprocess.Process,
    grace: float,
    on_timeout: Callable[[], None],
    *,
    group: bool = False,
) -> None:
    """Stop `process` and reap it.

    An already-exited child gets no signal. Otherwise send SIGTERM. `on_timeout`
    runs on the event loop if the child is still alive when `grace` elapses;
    the caller owns that warning. A timeout or a cancelled wait then sends
    SIGKILL. Reap finishes before cancellation propagates.
    """
    if group:
        terminate_group(process.pid)
        # Descendants can keep stdout open after the leader exits.
        escalation = asyncio.get_running_loop().call_later(
            grace, _kill_group, process.pid
        )
        try:
            await process.wait()
        finally:
            escalation.cancel()
            _kill_group(process.pid)
            await _reap(process)
        return
    deadline: asyncio.TimerHandle | None = None
    try:
        if process.returncode is None:
            process.send_signal(signal.SIGTERM)
            # A loop callback, not a task waiting on the child. A stopped
            # child must not be able to block the deadline.
            deadline = asyncio.get_running_loop().call_later(
                grace, _expire, process, on_timeout
            )
            await process.wait()
    finally:
        if deadline is not None:
            deadline.cancel()
        if process.returncode is None:
            process.kill()
        await _reap(process)


def terminate_group(pid: int) -> None:
    """Ask the child's process group to stop before reaping the leader."""
    with suppress(ProcessLookupError):
        try:
            os.killpg(pid, signal.SIGTERM)
        except PermissionError:
            # macOS reports EPERM for a group containing only an unreaped zombie.
            os.getpgid(pid)
            raise


def _kill_group(pid: int) -> None:
    with suppress(ProcessLookupError):
        os.killpg(pid, signal.SIGKILL)


async def _launch(
    argv: tuple[str, ...],
    *,
    stdin: int | None,
    stdout: int | None,
    stderr: int | None,
    env: dict[str, str] | None,
    cwd: Path | None,
    group: bool,
    pass_fds: tuple[int, ...],
) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        *argv,
        stdin=stdin,
        stdout=stdout,
        stderr=stderr,
        env=env,
        cwd=cwd,
        start_new_session=group,
        pass_fds=pass_fds,
    )


async def _cleanup(
    launch: asyncio.Task[asyncio.subprocess.Process],
    process: asyncio.subprocess.Process | None,
    group: bool,
) -> None:
    # Own the cleanup task so a further cancellation cannot drop it.
    work = asyncio.ensure_future(_release(launch, process, group))
    await _shielded(work)


async def _release(
    launch: asyncio.Task[asyncio.subprocess.Process],
    process: asyncio.subprocess.Process | None,
    group: bool,
) -> None:
    """Reap a child the caller will not receive.

    Cancelling the launch once lets the event loop close a child it has not
    returned. A process already returned is ours to drain and reap.
    """
    if process is None and not launch.done():
        if launch.cancelling() == 0:
            launch.cancel()
        await _join_launch(launch)
        return
    if process is None and not launch.cancelled():
        error = launch.exception()
        if error is not None:
            return
        process = launch.result()
    if process is not None:
        await _abandon(process, group)


async def _join_launch(launch: asyncio.Task[asyncio.subprocess.Process]) -> None:
    while not launch.done():
        try:
            await asyncio.shield(launch)
        except asyncio.CancelledError:
            continue
    if launch.cancelled():
        return
    error = launch.exception()
    if error is not None:
        raise error


async def _abandon(process: asyncio.subprocess.Process, group: bool) -> None:
    _close_stdin(process)
    draining = asyncio.ensure_future(_discard(process))
    try:
        await stop(process, 0, _quiet, group=group)
    finally:
        await _shielded(draining)


def _quiet() -> None:
    return None


def _close_stdin(process: asyncio.subprocess.Process) -> None:
    stdin = process.stdin
    if stdin is not None and not stdin.is_closing():
        stdin.close()


async def _discard(process: asyncio.subprocess.Process) -> None:
    streams = [
        stream for stream in (process.stdout, process.stderr) if stream is not None
    ]
    await asyncio.gather(*(drain(stream) for stream in streams))


async def drain(stream: asyncio.StreamReader) -> None:
    while await stream.read(65536):
        pass


def _expire(
    process: asyncio.subprocess.Process, on_timeout: Callable[[], None]
) -> None:
    if process.returncode is not None:
        return
    on_timeout()
    if process.returncode is None:
        process.kill()


async def _reap(process: asyncio.subprocess.Process) -> None:
    if process.returncode is not None:
        return
    waiting = asyncio.ensure_future(process.wait())
    await _shielded(waiting)


async def _shielded(task: asyncio.Task[object]) -> None:
    """Wait for `task` through repeated cancellation, then re-raise it."""
    cancelled: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            cancelled = error
    if cancelled is not None:
        if not task.cancelled():
            # A drain or reap failure must not replace the caller's cancellation.
            task.exception()
        raise cancelled
    if not task.cancelled():
        task.result()
