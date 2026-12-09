"""Process checks, and the guard for tests that wait on a process or a local peer."""

from __future__ import annotations

import os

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
