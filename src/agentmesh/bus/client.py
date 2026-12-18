"""One NATS connection: publish, subscribe, and request."""

from __future__ import annotations

import asyncio
import logging
import ssl
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType

import nats
from nats.aio.client import (
    DEFAULT_FLUSH_TIMEOUT,
    DEFAULT_INBOX_PREFIX,
    _default_error_callback,
)
from nats.aio.msg import Msg
from nats.aio.subscription import Subscription as NatsSubscription
from nats.aio.transport import TcpTransport
from nats.js import JetStreamContext
from nats.js.errors import NotFoundError

from agentmesh.bus.errors import (
    ConnectionClosed,
    ConnectionFailed,
    PayloadTooLarge,
    Timeout,
    failure,
)

logger = logging.getLogger(__name__)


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
    group: str | None = None
    headers: Mapping[str, str] = field(
        default_factory=lambda: MappingProxyType({}), hash=False
    )


class CoreIngressClient(nats.NATS):
    """Deliver Core messages synchronously in parser order."""

    def __init__(self, receive: Callable[[Message], None]) -> None:
        super().__init__()
        self._receive = receive

    def _build_message(  # pyrefly: ignore [bad-override]
        self,
        sid: int,
        subject: bytes,
        reply: bytes,
        data: bytes,
        headers: dict[str, str] | None,
    ) -> Msg | None:
        # nats-py 2.17 looks up the subscription first and skips its pending
        # buffer when this hook returns None.
        raw = super()._build_message(sid, subject, reply, data, headers)
        # JetStream publish responses belong to the request multiplexer.
        if subject.startswith(self._inbox_prefix + b"."):
            return raw
        message = _message(raw, self._subs[sid]._queue or None)
        try:
            self._receive(message)
        except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 - caller callback
            logger.warning("Core ingress callback failed: %s", type(error).__name__)


class Subscription:
    """Messages received on one subject."""

    def __init__(self, subscription: NatsSubscription) -> None:
        self._subscription = subscription

    async def next(self, timeout: float | None) -> Message:
        """Return the next message, waiting up to `timeout` seconds.

        Zero polls the queue. None waits until a message arrives or the link ends.
        """
        if timeout == 0:
            return _take_queued(self._subscription)
        received = await _call(self._subscription.next_msg(timeout=timeout))
        return _message(received, self._subscription._queue or None)


class Connection:
    """A connection to one NATS server."""

    def __init__(self, client: nats.NATS) -> None:
        self._client = client

    async def publish(
        self,
        subject: str,
        payload: bytes = b"",
        *,
        reply: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        """Queue a message on `subject` without waiting for the server."""
        await _call(
            self._client.publish(
                subject,
                payload,
                reply=_text(reply),
                headers=dict(headers) if headers else None,
            )
        )

    async def flush(self) -> None:
        """Wait until the server has the commands queued before this call."""
        client = self._client
        _require_open(client)
        # The library flush returns at once while reconnecting, because no
        # flusher is running to send the ping.
        if not client.is_connected:
            raise Timeout
        await _write_queued(client)
        await _call(client.flush())

    async def subscribe(
        self, subject: str, *, queue: str | None = None
    ) -> Subscription:
        """Listen for messages on `subject`."""
        subscription = await _call(self._client.subscribe(subject, queue=_text(queue)))
        return Subscription(subscription)

    async def request(self, subject: str, payload: bytes, *, timeout: float) -> Message:
        """Send `payload` to `subject` and return the reply."""
        _require_open(self._client)
        # The library stores a response future, then rejects an oversized
        # payload and leaves that future for the life of the connection.
        if len(payload) > self.max_payload:
            raise PayloadTooLarge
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
        if self._closing:
            return
        notice = self._on_disconnect
        client = self._client
        if notice is None:
            raise RuntimeError("disconnect callback installed without a caller")
        if client is None:
            raise ConnectionClosed("disconnect before the connection was accepted")
        if client.is_reconnecting:
            state = ConnectionState.RECONNECTING
        else:
            state = ConnectionState.CLOSED
        await notice(state)

    async def terminal(self, client: nats.NATS) -> None:
        """Report terminal loss before nats-py tries to drain the dead link."""
        if not client.is_closed:
            await client._connection_lost()
        await self.disconnected()


@asynccontextmanager
async def connect(
    url: str,
    *,
    user: str | None = None,
    password: str | None = None,
    token: str | None = None,
    tls: ssl.SSLContext | None = None,
    inbox_prefix: str | None = None,
    on_disconnect: Callable[[ConnectionState], Awaitable[None]] | None = None,
    reconnect: bool = True,
    bounded_close: bool = False,
    on_core_message: Callable[[Message], None] | None = None,
) -> AsyncGenerator[Connection]:
    """Connect for the block, optionally routing Core deliveries to a callback.

    Core ingress is synchronous and bypasses subscription queues. Use that
    connection only to register subscriptions, publish, and flush.
    """
    callbacks = ConnectionCallbacks(on_disconnect)
    early_terminal = on_disconnect is not None and not reconnect and bounded_close
    # Own the client here. nats.connect hides it, so a handshake error would
    # leave its socket open until the exception is discarded.
    client = (
        nats.NATS() if on_core_message is None else CoreIngressClient(on_core_message)
    )
    opened = False
    watcher: asyncio.Task[None] | None = None
    try:
        await client.connect(
            url,
            user=user,
            password=password,
            token=token,
            tls=tls,
            error_cb=callbacks.error,
            disconnected_cb=callbacks.disconnected
            if on_disconnect is not None and not early_terminal
            else None,
            allow_reconnect=reconnect,
            # The library's own forced flush waits forever when this is unset.
            flush_timeout=DEFAULT_FLUSH_TIMEOUT,
            inbox_prefix=DEFAULT_INBOX_PREFIX if inbox_prefix is None else inbox_prefix,
        )
        opened = True
        callbacks.accept(client)
        if early_terminal:
            watcher = asyncio.create_task(callbacks.terminal(client))
        yield Connection(client)
    finally:
        # Set before close: the library reports that close as a disconnect.
        callbacks.mark_closing()
        try:
            _drop_unsent(client)
            if bounded_close:
                await _close_bounded(client)
            elif opened:
                await _close_connected(client)
            else:
                await _close_rejected(client)
        finally:
            if watcher is not None:
                watcher.cancel()
                with suppress(asyncio.CancelledError):
                    await watcher


def _text(value: str | None) -> str:
    return "" if value is None else value


def _require_open(client: nats.NATS) -> None:
    if client.is_closed:
        raise ConnectionClosed


async def _write_queued(client: nats.NATS) -> None:
    """Write commands already queued, before the library sends its ping.

    The library writes PING straight to the socket and only then asks the
    flusher to write the queue, so a peer can answer that ping first. This
    wait stops at the same limit as that ping. The library's own forced flush
    waits without a limit unless connect sets one.
    """
    if client._pending_data_size == 0:
        return
    flusher = client._flusher_task
    if flusher is None or flusher.done():
        return
    written: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    try:
        await asyncio.wait_for(_until_written(client, written), DEFAULT_FLUSH_TIMEOUT)
    except TimeoutError:
        raise Timeout from None


async def _until_written(client: nats.NATS, written: asyncio.Future[None]) -> None:
    queue = client._flush_queue
    if queue is None:
        raise ConnectionClosed("cannot flush before connecting")
    await queue.put(written)
    await written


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
        _require_open(subscription._conn)
        raise Timeout
    subscription._pending_size -= len(received.data)
    subscription._pending_queue.task_done()
    return _message(received, subscription._queue or None)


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


async def _close_bounded(client: nats.NATS) -> None:
    """Finish closing even if the library marked the client closed before drain."""
    try:
        if not client.is_closed:
            async with asyncio.timeout(DEFAULT_FLUSH_TIMEOUT):
                await client.close()
    except TimeoutError, OSError, ConnectionFailed:
        pass
    finally:
        await _finish_close(client)


async def _finish_close(client: nats.NATS) -> None:
    # A failed drain skips the library's receive and transport cleanup.
    for subscription in client._subs.values():
        subscription._stop_processing()
        for receive in (subscription._pending_next_msgs_calls or {}).values():
            receive.cancel()
    client._subs.clear()

    transport = client._transport
    if isinstance(transport, TcpTransport) and transport._io_writer is not None:
        writer = transport._io_writer
        writer.transport.abort()
        # The drain deadline can cancel the shared close waiter. Keep caller
        # cancellation distinct from that already-cancelled child.
        (result,) = await asyncio.gather(writer.wait_closed(), return_exceptions=True)
        if isinstance(result, BaseException) and not isinstance(
            result, (asyncio.CancelledError, OSError)
        ):
            raise result
    elif transport is not None:
        transport.close()

    # A reset can raise from the library task that tried to close the link.
    for task in (
        client._reading_task,
        client._flusher_task,
        client._ping_interval_task,
    ):
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError, OSError):
                await task


def _drop_unsent(client: nats.NATS) -> None:
    """Drop queued writes when the socket is already gone.

    close writes pending bytes to the current transport. After a drop that
    transport is closed, and the write raises ConnectionResetError.
    """
    if client.is_connected:
        return
    client._pending.clear()
    client._pending_data_size = 0


def _message(msg: Msg, group: str | None = None) -> Message:
    reply = msg.reply if msg.reply else None
    return Message(
        subject=msg.subject,
        payload=msg.data,
        reply=reply,
        group=group,
        headers=MappingProxyType(msg.headers or {}),
    )


def _jetstream(connection: Connection, timeout: float) -> JetStreamContext:
    """Return a JetStream handle whose API calls wait `timeout` seconds.

    The library handle otherwise waits five seconds, which is not the
    caller's deadline.
    """
    return connection._client.jetstream(timeout=timeout)


async def _absent(operation: Awaitable[object]) -> bool:
    """Return whether JetStream reports that the object is missing."""
    try:
        await operation
    except NotFoundError:
        return True
    except Exception as error:
        translated = failure(error)
        if translated is None:
            raise
        raise translated from error
    else:
        return False


async def _call[T](operation: Awaitable[T]) -> T:
    """Await `operation`, translating the library errors the bus reports."""
    try:
        return await operation
    except Exception as error:
        translated = failure(error)
        if translated is None:
            raise
        raise translated from error
