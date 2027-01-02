"""Own one unsettled pull per worker. The broker queues later jobs."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from itertools import cycle
from uuid import UUID

from tachles.bus.client import Connection, Message
from tachles.bus.consumers import Consumer, Delivery
from tachles.bus.errors import BusError, Timeout
from tachles.contract.subjects import MESH_STREAM
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.link import AgentLink, Settlement
from tachles.sidecar.notices import Notice, NoticeKind

logger = logging.getLogger(__name__)

# Limit how long a quiet pool can hold up a private inbox.
PULL_SLICE_SECONDS = 0.1


async def receive(
    bus: Connection,
    names: tuple[str, ...],
    link: AgentLink,
    settings: SidecarSettings,
    report: Callable[[Notice], None],
) -> None:
    consumers = [(name, Consumer(bus, MESH_STREAM, name)) for name in names]
    # Leave part of the I/O budget for a delivery sent just before pull expiry.
    expires = min(PULL_SLICE_SECONDS, link.io_timeout / 2)
    for name, consumer in cycle(consumers):
        await link.ready.wait()
        try:
            delivery = await consumer.next(link.io_timeout, expires=expires)
        except Timeout:
            continue
        try:
            await _deliver(name, delivery, link, settings, report)
        except BusError as error:
            # An ACK whose reply was lost may already be final.
            logger.warning(
                "Settlement uncertain for %s sequence %d: %s",
                name,
                delivery.sequence,
                type(error).__name__,
            )


async def _deliver(
    name: str,
    delivery: Delivery,
    link: AgentLink,
    settings: SidecarSettings,
    report: Callable[[Notice], None],
) -> None:
    item = link.decode(
        Message(delivery.subject, delivery.payload, None, headers=delivery.headers)
    )
    try:
        reference = (
            UUID(delivery.in_reply_to) if delivery.in_reply_to is not None else None
        )
    except ValueError:
        logger.warning("Invalid durable reply reference")
        await delivery.term(timeout=link.io_timeout)
        return
    if item is None or reference != item.envelope.in_reply_to:
        await delivery.term(timeout=link.io_timeout)
        return
    if not link.ready.is_set():
        return
    message = item.envelope
    item.consumer = name
    item.sequence = delivery.sequence
    item.attempt = delivery.attempt
    item.group = link.group if name == link.group else None
    if link.dedicated:
        link.delivery_deadline = (
            asyncio.get_running_loop().time() + settings.turn_timeout
        )
    with link.track(item) as outcome:
        confirmed = await _keep_alive(
            outcome, delivery, settings, link.io_timeout, link.delivery_deadline
        )
        result = await outcome
    if (
        result is Settlement.RETRY
        or (result is Settlement.UNAVAILABLE and link.ready.is_set())
    ) and delivery.attempt >= settings.max_deliver:
        logger.warning(
            "Exhausted %s on %s sequence %d attempt %d",
            message.id,
            name,
            delivery.sequence,
            delivery.attempt,
        )
        report(
            Notice(
                NoticeKind.EXHAUSTED,
                message.id,
                consumer=name,
                sequence=delivery.sequence,
                attempt=delivery.attempt,
                stream=MESH_STREAM,
            )
        )
    elif not confirmed or (
        link.delivery_deadline is not None
        and asyncio.get_running_loop().time() >= link.delivery_deadline
    ):
        return
    elif result is Settlement.TERM:
        await delivery.term(timeout=link.io_timeout)
    elif result is Settlement.ACK:
        await delivery.ack(timeout=link.io_timeout)
    elif result is Settlement.RETRY:
        index = min(delivery.attempt, len(settings.retry_delays)) - 1
        await delivery.nak(delay=settings.retry_delays[index], timeout=link.io_timeout)


async def _keep_alive(
    outcome: asyncio.Future[Settlement],
    delivery: Delivery,
    settings: SidecarSettings,
    io_timeout: float,
    deadline: float | None = None,
) -> bool:
    """Return whether progress remained confirmed through the heartbeat window."""
    loop = asyncio.get_running_loop()
    if deadline is None:
        deadline = loop.time() + settings.turn_timeout
    while not outcome.done():
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        await asyncio.wait(
            (outcome,), timeout=min(settings.heartbeat_interval, remaining)
        )
        remaining = deadline - loop.time()
        if not outcome.done() and remaining > 0:
            try:
                await delivery.in_progress(
                    timeout=min(io_timeout, settings.heartbeat_interval, remaining)
                )
            except BusError as error:
                # Keep the local turn exclusive even if a peer can retry it.
                logger.warning(
                    "Progress uncertain for sequence %d: %s",
                    delivery.sequence,
                    type(error).__name__,
                )
                return False
    return True
