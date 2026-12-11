"""Process checks, and the guard for tests that wait on a process or a local peer."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import threading
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from functools import wraps

# Seconds after which a test that waits on a process or a local peer gives
# up. A guard against a hung test, never the proof of an outcome.
HUNG_TEST_GUARD = 30


async def wait_through_guard(work: asyncio.Future[object]) -> bool:
    """Wait for work under a wall-clock guard independent of loop.time()."""
    loop = asyncio.get_running_loop()
    expired = loop.create_future()
    timer = threading.Timer(
        HUNG_TEST_GUARD, loop.call_soon_threadsafe, args=(expired.cancel,)
    )
    timer.daemon = True
    timer.start()
    try:
        done, _ = await asyncio.wait(
            (work, expired), return_when=asyncio.FIRST_COMPLETED
        )
        return work in done
    finally:
        timer.cancel()
        expired.cancel()


def guard_process_test[**P, T](
    test: Callable[P, Awaitable[T]],
) -> Callable[P, Awaitable[T]]:
    """Bound a scenario even if its task defers cancellation."""

    @wraps(test)
    async def guarded(*args: P.args, **kwargs: P.kwargs) -> T:
        work = asyncio.ensure_future(test(*args, **kwargs))
        try:
            if await wait_through_guard(work):
                return work.result()
            raise TimeoutError("process test exceeded its hung-test guard")
        finally:
            if not work.done():
                work.cancel()
                work.add_done_callback(_observe_failure)

    return guarded


def _observe_failure(work: asyncio.Future[object]) -> None:
    if not work.cancelled():
        work.exception()


def kill(pid: int) -> None:
    """Kill a fixture process if it still exists."""
    with contextlib.suppress(ProcessLookupError):
        os.kill(pid, signal.SIGKILL)


def is_running(pid: int) -> bool:
    """Return whether a process with `pid` exists."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def is_stopped(pid: int) -> bool:
    """Return whether `pid` is stopped, without collecting its wait status."""
    try:
        info = os.waitid(os.P_PID, pid, os.WSTOPPED | os.WNOHANG | os.WNOWAIT)
    except ChildProcessError:
        return False
    return info is not None and info.si_code == os.CLD_STOPPED


@dataclass
class Watch:
    """Whether the independent hang guard has fired."""

    fired: bool = False


@contextlib.contextmanager
def watchdog(pid: int) -> Iterator[Watch]:
    """Continue and kill `pid` if the block is still running after the guard.

    The timer does not use the event loop. A block that finishes first leaves
    the guard idle.
    """
    watch = Watch()

    def trip() -> None:
        watch.fired = True
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGCONT)
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)

    timer = threading.Timer(HUNG_TEST_GUARD, trip)
    timer.daemon = True
    timer.start()
    try:
        yield watch
    finally:
        timer.cancel()
