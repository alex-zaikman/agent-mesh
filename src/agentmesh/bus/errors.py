"""Errors raised by the bus."""

from __future__ import annotations

from nats.errors import (
    BadSubjectError,
    ConnectionClosedError,
    MaxPayloadError,
    NoRespondersError,
)
from nats.errors import (
    TimeoutError as NatsTimeoutError,
)
from nats.js.errors import APIError, NoStreamResponseError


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


class NotStored(BusError):
    """A publish that no stream stored."""


class Rejected(BusError):
    """A JetStream request the server refused."""


def failure(error: BaseException) -> BusError | None:
    """Return the bus error for a library failure, or None when it is not one."""
    if isinstance(error, BadSubjectError):
        return InvalidSubject(str(error))
    if isinstance(error, MaxPayloadError):
        return PayloadTooLarge(str(error))
    if isinstance(error, ConnectionClosedError):
        return ConnectionClosed(str(error))
    if isinstance(error, NatsTimeoutError):
        return Timeout(str(error))
    if isinstance(error, NoRespondersError):
        return NoResponders(str(error))
    if isinstance(error, NoStreamResponseError):
        return NotStored(str(error))
    if isinstance(error, APIError):
        return Rejected(str(error))
    if isinstance(error, ValueError):
        return Rejected(str(error))
    return None
