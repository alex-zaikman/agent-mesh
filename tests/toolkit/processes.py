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


def guard_process_test[**P, T](
    test: Callable[P, Awaitable[T]],
) -> Callable[P, Awaitable[T]]:
    """Bound the test task itself, including waits on the runtime API."""

    @wraps(test)
    async def guarded(*args: P.args, **kwargs: P.kwargs) -> T:
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        assert task is not None
        tripped = threading.Event()

        def expire() -> None:
            tripped.set()
            loop.call_soon_threadsafe(task.cancel)

        timer = threading.Timer(HUNG_TEST_GUARD, expire)
        timer.daemon = True
        timer.start()
        try:
            return await test(*args, **kwargs)
        except asyncio.CancelledError:
            if tripped.is_set():
                raise TimeoutError(
                    "process test exceeded its hung-test guard"
                ) from None
            raise
        finally:
            timer.cancel()

    return guarded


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
