"""Durable pull consumers, and the four answers to one delivery."""

from __future__ import annotations

import contextlib
import json
from dataclasses import dataclass
from enum import StrEnum

from nats.aio.client import DEFAULT_FLUSH_TIMEOUT
from nats.js import JetStreamContext
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy, Header, StatusCode
from nats.js.errors import NotFoundError

from agentmesh.bus.client import Connection, _absent, _call, _jetstream
from agentmesh.bus.errors import Rejected, Timeout, failure

_NANOSECONDS = 1_000_000_000
_NOTHING = (StatusCode.NO_MESSAGES, StatusCode.REQUEST_TIMEOUT)


class Deliver(StrEnum):
    """Where a new consumer starts reading."""

    ALL = "all"
    NEW = "new"


@dataclass(frozen=True)
class Delivery:
    """One message a consumer pulled."""

    subject: str
    payload: bytes
    sequence: int
    _connection: Connection
    _ack: str

    async def ack(self, *, timeout: float) -> None:
        """Tell the server this delivery is done."""
        await self._answer(b"", timeout)

    async def nak(self, *, delay: float = 0, timeout: float) -> None:
        """Ask for this delivery again.

        `delay` is seconds. Zero asks for it now.
        """
        body = b"-NAK"
        if delay:
            wait = json.dumps({"delay": int(delay * _NANOSECONDS)})
            body = f"-NAK {wait}".encode()
        await self._answer(body, timeout)

    async def in_progress(self, *, timeout: float) -> None:
        """Tell the server this delivery is still being handled."""
        await self._answer(b"+WPI", timeout)

    async def term(self, *, timeout: float) -> None:
        """Stop any further delivery of this message."""
        await self._answer(b"+TERM", timeout)

    async def _answer(self, body: bytes, timeout: float) -> None:
        # A request, not a publish: the reply means the server has applied it.
        await self._connection.request(self._ack, body, timeout=timeout)


class Consumer:
    """A pull handle for one durable consumer."""

    def __init__(self, connection: Connection, stream: str, durable: str) -> None:
        self._connection = connection
        self._stream = stream
        self._durable = durable

    async def next(self, timeout: float) -> Delivery:
        """Return the next delivery, waiting up to `timeout` seconds.

        A timeout of zero asks for a delivery that is already waiting. It
        does not wait for one to arrive.
        """
        if timeout == 0:
            # The server answers at once, with the delivery or with 404.
            # The wait below is that round trip, the same bound a flush uses.
            request = {"batch": 1, "no_wait": True}
            round_trip = DEFAULT_FLUSH_TIMEOUT
        else:
            request = {"batch": 1, "expires": int(timeout * _NANOSECONDS)}
            round_trip = timeout
        # A core request cannot carry this reply. The server writes the
        # stored subject on the message, not the inbox, so the request
        # demux never sees it. A subscription on the inbox does.
        client = self._connection._client
        inbox = client.new_inbox()
        waiting = await _call(client.subscribe(inbox))
        try:
            await _call(
                client.publish(
                    f"$JS.API.CONSUMER.MSG.NEXT.{self._stream}.{self._durable}",
                    json.dumps(request).encode(),
                    reply=inbox,
                )
            )
            received = await _call(waiting.next_msg(timeout=round_trip))
        finally:
            with contextlib.suppress(Exception):
                await waiting.unsubscribe()
        status = (
            None if received.headers is None else received.headers.get(Header.STATUS)
        )
        if status in _NOTHING:
            raise Timeout
        if status is not None:
            description = (
                received.headers.get(Header.DESCRIPTION) if received.headers else None
            )
            raise Rejected(description or status)
        return Delivery(
            subject=received.subject,
            payload=received.data,
            sequence=received.metadata.sequence.stream,
            _connection=self._connection,
            _ack=received.reply,
        )


async def add_consumer(
    connection: Connection,
    stream: str,
    durable: str,
    filter: str,
    *,
    deliver: Deliver | None = None,
    ack_wait: float | None = None,
    timeout: float,
) -> Consumer:
    """Create a durable pull consumer, or refuse when `durable` already exists.

    A second handle for the same durable is `bind_consumer`.
    """
    jetstream = _jetstream(connection, timeout)
    if not await _absent(jetstream.consumer_info(stream, durable, timeout=timeout)):
        raise Rejected("consumer already exists")
    # Pull: no deliver subject. Explicit ack is required on a work queue, and
    # it is the server's zero value nowhere, so it is always sent.
    await _create_consumer(
        jetstream,
        stream,
        ConsumerConfig(
            name=durable,
            durable_name=durable,
            ack_policy=AckPolicy.EXPLICIT,
            filter_subject=filter,
            deliver_policy=None if deliver is None else DeliverPolicy(deliver),
            ack_wait=ack_wait,
        ),
        timeout,
    )
    return Consumer(connection, stream, durable)


async def _create_consumer(
    jetstream: JetStreamContext,
    stream: str,
    config: ConsumerConfig,
    timeout: float,
) -> None:
    """Create `config` and refuse when that durable is already there.

    The library leaves the action empty, and an empty action updates the
    consumer. Two creates that both saw the name missing would then replace
    the filter. `action` create refuses the second instead.
    """
    subject = f"{jetstream._prefix}.CONSUMER.CREATE.{stream}.{config.name}"
    if config.filter_subject and config.filter_subject != ">":
        subject = f"{subject}.{config.filter_subject}"
    request = {"stream_name": stream, "config": config.as_dict(), "action": "create"}
    await _call(
        jetstream._api_request(subject, json.dumps(request).encode(), timeout=timeout)
    )


@dataclass(frozen=True)
class ConsumerView:
    """The fields that decide whether a consumer is one durable pull."""

    durable: str | None
    ack_policy: str | None
    deliver_subject: str | None
    filters: tuple[str, ...]


async def consumer_view(
    connection: Connection,
    stream: str,
    durable: str,
    *,
    timeout: float,
) -> ConsumerView:
    """Return the live durable name, ack policy, deliver subject, and filters."""
    info = await _call(
        _jetstream(connection, timeout).consumer_info(stream, durable, timeout=timeout)
    )
    config = info.config
    filters: list[str] = []
    if config.filter_subject:
        filters.append(config.filter_subject)
    if config.filter_subjects:
        filters.extend(
            subject for subject in config.filter_subjects if subject not in filters
        )
    return ConsumerView(
        durable=config.durable_name,
        ack_policy=_ack_policy(config.ack_policy),
        deliver_subject=config.deliver_subject,
        filters=tuple(filters),
    )


def _ack_policy(policy: AckPolicy | str | None) -> str | None:
    if isinstance(policy, AckPolicy):
        return policy.value
    return policy


async def delete_consumer(
    connection: Connection,
    stream: str,
    durable: str,
    *,
    timeout: float,
) -> None:
    """Delete the durable consumer `durable` from `stream`.

    A consumer that is already gone is a successful delete.
    """
    try:
        await _jetstream(connection, timeout).delete_consumer(stream, durable)
    except NotFoundError:
        return
    except Exception as error:
        translated = failure(error)
        if translated is None:
            raise
        raise translated from error


async def bind_consumer(
    connection: Connection,
    stream: str,
    durable: str,
    *,
    timeout: float,
) -> Consumer:
    """Attach to a durable consumer that already exists."""
    await _call(
        _jetstream(connection, timeout).consumer_info(stream, durable, timeout=timeout)
    )
    return Consumer(connection, stream, durable)
