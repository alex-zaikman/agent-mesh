"""Process checks, and the guard for tests that wait on a process or a local peer."""

from __future__ import annotations

import contextlib
import os
import signal
import threading
from collections.abc import Iterator
from dataclasses import dataclass

# Seconds after which a test that waits on a process or a local peer gives
# up. A guard against a hung test, never the proof of an outcome.
HUNG_TEST_GUARD = 30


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
