"""Errors raised by a runtime."""

from __future__ import annotations

import os


class LifecycleError(Exception):
    """A start, wake, or stop the runtime's state does not allow."""


class _ErrnoFailure(Exception):
    """A child operation that failed with an errno and no other detail."""

    def __init__(self, errno: int) -> None:
        self.errno = errno
        super().__init__(f"{errno}: {os.strerror(errno)}")


class LaunchError(_ErrnoFailure):
    """The child process could not be started."""


class InputError(_ErrnoFailure):
    """The turn input could not be written."""


class ExitError(Exception):
    """The child process exited with a failure status."""

    def __init__(self, status: int) -> None:
        self.status = status
        super().__init__(f"status {status}")
