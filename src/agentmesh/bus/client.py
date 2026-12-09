"""One NATS connection: publish, subscribe, and request."""

from __future__ import annotations

import asyncio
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
        if timeout == 0:
            return _take_queued(self._subscription)
        received = await _call(self._subscription.next_msg(timeout=timeout))
        return _message(received)


class Connection:
    """A connection to one NATS server."""

    def __init__(self, client: nats.NATS) -> None:
        self._client = client

    async def publish(
        self, subject: str, payload: bytes = b"", *, reply: str | None = None
    ) -> None:
        """Queue a message on `subject` without waiting for the server."""
        await _call(self._client.publish(subject, payload, reply=_text(reply)))

    async def flush(self) -> None:
        """Wait until the server has answered a ping for the queued commands."""
        if self._client.is_closed:
            raise ConnectionClosed
        # The library flush returns at once while reconnecting, because no
        # flusher is running to send the ping.
        if not self._client.is_connected:
            raise Timeout
        # The library writes PING before the queued commands, so a peer can
        # answer that ping before it has read them.
        await self._client._flush_pending(force_flush=True)
        await _call(self._client.flush())

    async def subscribe(
        self, subject: str, *, queue: str | None = None
    ) -> Subscription:
        """Listen for messages on `subject`."""
        subscription = await _call(self._client.subscribe(subject, queue=_text(queue)))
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
    # Own the client here. nats.connect hides it, so a handshake error would
    # leave its socket open until the exception is discarded.
    client = nats.NATS()
    opened = False
    try:
        await client.connect(
            url,
            user=user,
            password=password,
            token=token,
            error_cb=callbacks.error,
            disconnected_cb=callbacks.disconnected,
            allow_reconnect=reconnect,
        )
        opened = True
        callbacks.accept(client)
        yield Connection(client)
    finally:
        # Set before close: the library reports that close as a disconnect.
        callbacks.mark_closing()
        _drop_unsent(client)
        if opened:
            await _close_connected(client)
        else:
            await _close_rejected(client)


def _text(value: str | None) -> str:
    return "" if value is None else value


def _take_queued(subscription: NatsSubscription) -> Message:
    """Return one queued message, or say why there is none.

    The library's next_msg checks that the connection is closed before it
    reads the queue, and a zero timeout finishes before that read, so the
    caller would time out while the message stays queued. Taking it here is
    one step, so a second caller cannot wait forever.
    """
    try:
        received = subscription._pending_queue.get_nowait()
    except asyncio.QueueEmpty:
        if subscription._conn.is_closed:
            raise ConnectionClosed
        raise Timeout
    subscription._pending_size -= len(received.data)
    subscription._pending_queue.task_done()
    return _message(received)


async def _close_connected(client: nats.NATS) -> None:
    """Close a client that finished the handshake.

    close writes pending bytes and then drains. A peer that has already
    reset still looks connected, and that drain raises ConnectionResetError.
    """
    try:
        await _call(client.close())
    except ConnectionResetError:
        transport = client._transport
        if transport is not None:
            transport.close()


async def _close_rejected(client: nats.NATS) -> None:
    """Close a socket the handshake did not accept.

    close reports that dead socket through the error callback, which raises
    the handshake failure. Swallowing it here keeps the original error.
    """
    try:
        await client.close()
    except ConnectionFailed:
        return


def _drop_unsent(client: nats.NATS) -> None:
    """Drop queued writes when the socket is already gone.

    close writes pending bytes to the current transport. After a drop that
    transport is closed, and the write raises ConnectionResetError.
    """
    if client.is_connected:
        return
    client._pending.clear()
    client._pending_data_size = 0


def _message(msg: Msg) -> Message:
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
