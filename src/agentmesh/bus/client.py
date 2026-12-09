"""One NATS connection: publish, subscribe, and request."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import StrEnum

import nats
from nats.aio.client import _default_error_callback
from nats.aio.msg import Msg
from nats.aio.subscription import Subscription as NatsSubscription
from nats.errors import (
    BadSubjectError,
    ConnectionClosedError,
    MaxPayloadError,
    NoRespondersError,
)
from nats.errors import (
    TimeoutError as NatsTimeoutError,
)

from agentmesh.bus.errors import (
    ConnectionClosed,
    ConnectionFailed,
    InvalidSubject,
    NoResponders,
    PayloadTooLarge,
    Timeout,
)


class ConnectionState(StrEnum):
    """Why `on_disconnect` was called."""

    RECONNECTING = "reconnecting"
    CLOSED = "closed"


@dataclass(frozen=True)
class Message:
    """A message delivered by the server."""

    subject: str
    payload: bytes
    reply: str | None


class Subscription:
    """Messages received on one subject."""

    def __init__(self, subscription: NatsSubscription) -> None:
        self._subscription = subscription

    async def next(self, timeout: float) -> Message:
        """Return the next message, waiting up to `timeout` seconds.

        A timeout of zero returns a message that is already queued.
        """
        if timeout == 0 and self._subscription.pending_msgs == 0:
            raise Timeout
        # Zero is not passed on. asyncio treats it as an already-finished
        # wait, so a queued message would time out before the loop runs.
        library_timeout = None if timeout == 0 else timeout
        received = await _call(self._subscription.next_msg(timeout=library_timeout))
        return _message(received)


class Connection:
    """A connection to one NATS server."""

    def __init__(self, client: nats.NATS) -> None:
        self._client = client

    async def publish(
        self, subject: str, payload: bytes = b"", *, reply: str | None = None
    ) -> None:
        """Queue a message on `subject` without waiting for the server."""
        await _call(
            self._client.publish(subject, payload, reply="" if reply is None else reply)
        )

    async def flush(self) -> None:
        """Wait until the server has answered a ping for the queued commands."""
        await _call(self._client.flush())

    async def subscribe(
        self, subject: str, *, queue: str | None = None
    ) -> Subscription:
        """Listen for messages on `subject`."""
        subscription = await _call(
            self._client.subscribe(subject, queue="" if queue is None else queue)
        )
        return Subscription(subscription)

    async def request(self, subject: str, payload: bytes, *, timeout: float) -> Message:
        """Send `payload` to `subject` and return the reply."""
        received = await _call(self._client.request(subject, payload, timeout=timeout))
        return _message(received)

    @property
    def max_payload(self) -> int:
        """Return the largest payload the server accepts."""
        return self._client.max_payload


class ConnectionCallbacks:
    """Flags for one connection, read by its library callbacks."""

    def __init__(
        self,
        on_disconnect: Callable[[ConnectionState], Awaitable[None]] | None,
    ) -> None:
        self._on_disconnect = on_disconnect
        self._client: nats.NATS | None = None
        self._accepted = False
        self._closing = False

    def accept(self, client: nats.NATS) -> None:
        """Record the client `connect` has just returned."""
        self._client = client
        self._accepted = True

    def mark_closing(self) -> None:
        """Ignore the disconnect notice the library runs from close."""
        self._closing = True

    async def error(self, error: Exception) -> None:
        """Fail the first attempt, then let the library log later errors."""
        if self._accepted:
            await _default_error_callback(error)
            return
        # The library retries a refused dial for about two minutes inside
        # server selection, and allow_reconnect does not stop it. This is
        # not an OSError, a NATS error, or asyncio.TimeoutError, so the
        # first attempt leaves that loop.
        raise ConnectionFailed(str(error)) from error

    async def disconnected(self) -> None:
        """Report a drop that this side did not start by closing."""
        notice = self._on_disconnect
        if self._closing or notice is None:
            return
        client = self._client
        assert client is not None, "disconnect before the connection was accepted"
        if client.is_reconnecting:
            state = ConnectionState.RECONNECTING
        else:
            state = ConnectionState.CLOSED
        await notice(state)


@asynccontextmanager
async def connect(
    url: str,
    *,
    user: str | None = None,
    password: str | None = None,
    token: str | None = None,
    on_disconnect: Callable[[ConnectionState], Awaitable[None]] | None = None,
    reconnect: bool = True,
) -> AsyncGenerator[Connection]:
    """Connect to `url` for the length of the block, then close."""
    callbacks = ConnectionCallbacks(on_disconnect)
    credentials: dict[str, str] = {}
    if user is not None:
        credentials["user"] = user
    if password is not None:
        credentials["password"] = password
    if token is not None:
        credentials["token"] = token
    client = await nats.connect(
        url,
        error_cb=callbacks.error,
        disconnected_cb=callbacks.disconnected,
        allow_reconnect=reconnect,
        **credentials,
    )
    try:
        callbacks.accept(client)
        yield Connection(client)
    finally:
        # Set before close: the library reports that close as a disconnect.
        callbacks.mark_closing()
        await _call(client.close())


def _message(msg: Msg) -> Message:
    """Copy a library message, storing an empty reply as `None`."""
    reply = msg.reply if msg.reply else None
    return Message(subject=msg.subject, payload=msg.data, reply=reply)


async def _call[T](operation: Awaitable[T]) -> T:
    """Await `operation`, translating the library errors the bus reports."""
    try:
        return await operation
    except BadSubjectError as error:
        raise InvalidSubject(str(error)) from error
    except MaxPayloadError as error:
        raise PayloadTooLarge(str(error)) from error
    except ConnectionClosedError as error:
        raise ConnectionClosed(str(error)) from error
    except NatsTimeoutError as error:
        raise Timeout(str(error)) from error
    except NoRespondersError as error:
        raise NoResponders(str(error)) from error
