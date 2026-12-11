"""Peers for durable-pull permission tests."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager

from agentmesh.broker.directory import Credential, Directory
from agentmesh.bus.client import Connection, connect
from agentmesh.bus.consumers import Consumer, Delivery, add_consumer
from agentmesh.bus.streams import Retention, add_stream
from agentmesh.contract.spawn import SpawnContract, Subscription
from agentmesh.spawner.pull import Pulls

TIMEOUT = 5.0


def listen(credential: Credential, subject: str) -> Subscription:
    """Return the issued subscription for `subject`."""
    contract = credential.contract
    assert contract is not None
    return next(item for item in contract.subscriptions if item.subject == subject)


async def allow(
    pulls: Pulls,
    connection: Connection,
    credential: Credential,
    subject: str,
    *,
    heard_by: Credential | None = None,
    after_read: Callable[[], Awaitable[None]] | None = None,
) -> None:
    """Grant `credential` the shared ship pull of `subject`.

    `heard_by` is another issuance's subscription for that subject. The grant
    is still asked for `credential`, which is how a crossed subscription is
    refused.
    """
    await pulls.authorize(
        connection,
        credential,
        listen(heard_by or credential, subject),
        "ORDERS",
        "ship",
        timeout=TIMEOUT,
        after_read=after_read,
    )


async def workers(directory: Directory) -> tuple[Credential, ...]:
    """Issue the two shared workers, the in-flight one, the reader, and the sender."""
    first = await directory.issue(
        SpawnContract(
            "first",
            can_talk_to=["orders.>"],
            listen_to=["orders.created"],
            durable=True,
            queue_group="ship",
        )
    )
    second = await directory.issue(
        SpawnContract(
            "second",
            can_talk_to=["orders.>"],
            listen_to=["orders.created"],
            durable=True,
            queue_group="ship",
        )
    )
    third = await directory.issue(
        SpawnContract(
            "third",
            can_talk_to=["orders.>"],
            listen_to=["orders.created"],
            durable=True,
            queue_group="ship",
        )
    )
    reader = await directory.issue(
        SpawnContract(
            "reader",
            can_talk_to=["orders.>"],
            listen_to=["orders.other"],
            durable=True,
            queue_group="ship",
        )
    )
    sender = await directory.issue(SpawnContract("sender", can_talk_to=["orders.>"]))
    return first, second, third, reader, sender


async def stream(connection: Connection, subject: str) -> None:
    """Create the orders stream and the shared consumer."""
    await add_stream(
        connection,
        "ORDERS",
        ["orders.>"],
        retention=Retention.LIMITS,
        timeout=TIMEOUT,
    )
    await add_consumer(connection, "ORDERS", "ship", subject, timeout=TIMEOUT)


def _session(
    url: str, credential: Credential
) -> AbstractAsyncContextManager[Connection]:
    """Connect as `credential` for one action."""
    return connect(
        url,
        user=credential.user,
        password=credential.password,
        inbox_prefix=credential.inbox_prefix,
        reconnect=False,
    )


async def publish(url: str, sender: Credential, subject: str, payload: bytes) -> None:
    """Publish `payload` on `subject` as `sender`."""
    async with _session(url, sender) as connection:
        await connection.publish(subject, payload)
        await connection.flush()


async def store(url: str, sender: Credential, payload: bytes) -> None:
    """Publish `payload` on the replacement subject."""
    await publish(url, sender, "orders.other", payload)


async def pull(
    url: str, credential: Credential, *, timeout: float = TIMEOUT
) -> Delivery:
    """Pull the next delivery with `credential`."""
    async with _session(url, credential) as connection:
        return await Consumer(connection, "ORDERS", "ship").next(timeout=timeout)


async def acked(url: str, credential: Credential) -> bytes:
    """Pull the next delivery, ack it, and return the payload."""
    async with _session(url, credential) as connection:
        delivered = await Consumer(connection, "ORDERS", "ship").next(timeout=TIMEOUT)
        await delivered.ack(timeout=TIMEOUT)
        return delivered.payload
