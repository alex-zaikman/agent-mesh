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

# JetStream reports two forms of a wrong last sequence.
WRONG_SEQUENCE = (10071, 10164)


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


class StreamFull(Rejected):
    """The stream rejected new storage at its configured limit."""


# JetStream JSStreamStoreFailedErr. The same code covers other storage errors.
_STORE_FAILED = 10077


def failure(error: BaseException) -> BusError | None:
    """Return the bus error for a library failure, or None when it is not one."""
    match error:
        case BadSubjectError():
            return InvalidSubject(str(error))
        case MaxPayloadError():
            return PayloadTooLarge(str(error))
        case ConnectionClosedError():
            return ConnectionClosed(str(error))
        case NatsTimeoutError():
            return Timeout(str(error))
        case NoRespondersError():
            return NoResponders(str(error))
        case NoStreamResponseError():
            return NotStored(str(error))
        case APIError(err_code=_code) if (
            _code == _STORE_FAILED
            and error.description
            in ("maximum bytes exceeded", "maximum messages exceeded")
        ):
            return StreamFull(str(error))
        case APIError():
            return Rejected(str(error))
        case ValueError():
            return Rejected(str(error))
        case _:
            return None
