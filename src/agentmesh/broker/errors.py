"""Errors raised by the broker."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from agentmesh.broker.directory import Credential


class Unconfirmed(Exception):
    """A reload whose result the server has not shown yet.

    `credential` is the user the timed-out call wrote, when it has one, so
    the caller can revoke it. It is not a confirmation that the server has
    applied that file.
    """

    def __init__(self, message: str, credential: Credential | None = None) -> None:
        super().__init__(message)
        self.credential = credential


class ReloadRejected(Exception):
    """A reload the server refused, keeping its previous configuration."""


class ServerStopped(Exception):
    """The server process is gone."""


class NotIssued(Exception):
    """A name or credential that is not a current issuance."""


class ServerStartError(Exception):
    """A local server that could not be started, with the server's own reason."""

    def __init__(self, reason: str, log_tail: str = "", pid: int | None = None) -> None:
        super().__init__(f"{reason}\n{log_tail}" if log_tail else reason)
        self.pid = pid
