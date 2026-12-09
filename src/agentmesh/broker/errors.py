"""Errors raised by the broker."""

from __future__ import annotations


class ServerStartError(Exception):
    """A local server that could not be started, with the server's own reason."""

    def __init__(self, reason: str, log_tail: str = "", pid: int | None = None) -> None:
        super().__init__(f"{reason}\n{log_tail}" if log_tail else reason)
        self.pid = pid
