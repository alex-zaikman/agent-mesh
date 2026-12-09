"""Errors raised by the bus."""

from __future__ import annotations


class BusError(Exception):
    """A failure talking to the bus."""


class ConnectionFailed(BusError):
    """A connection the server did not accept."""


class ConnectionClosed(BusError):
    """A connection that is already closed."""


class Timeout(BusError):
    """An operation that was not finished in time."""


class NoResponders(BusError):
    """A request that nobody answered."""


class PayloadTooLarge(BusError):
    """A payload larger than the server accepts."""


class InvalidSubject(BusError):
    """A subject that is empty or rejected by the subject check."""
