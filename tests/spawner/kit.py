"""Peers for durable-pull permission tests."""

from __future__ import annotations

from collections.abc import AsyncIterator

from agentmesh.broker.directory import Credential, Directory
from agentmesh.bus.client import Connection, connect
from agentmesh.bus.consumers import Consumer, Delivery, add_consumer
from agentmesh.bus.streams import Retention, add_stream
from agentmesh.contract.spawn import SpawnContract, Subscription

TIMEOUT = 5.0


def listen(credential: Credential, subject: str) -> Subscription:
    """Return the issued subscription for `subject`."""
    return next(
        item for item in credential.contract.subscriptions if item.subject == subject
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


def as_operator(url: str, credential: Credential) -> AsyncIterator[Connection]:
    """Connect as the provisioning user."""
    return connect(
        url,
        user=credential.user,
        password=credential.password,
        inbox_prefix=credential.inbox_prefix,
        reconnect=False,
    )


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


async def store(url: str, sender: Credential, payload: bytes) -> None:
    """Publish `payload` on the replacement subject."""
    async with connect(
        url,
        user=sender.user,
        password=sender.password,
        inbox_prefix=sender.inbox_prefix,
        reconnect=False,
    ) as connection:
        await connection.publish("orders.other", payload)
        await connection.flush()


async def pull(
    url: str, credential: Credential, *, timeout: float = TIMEOUT
) -> Delivery:
    """Pull the next delivery with `credential`."""
    async with connect(
        url,
        user=credential.user,
        password=credential.password,
        inbox_prefix=credential.inbox_prefix,
        reconnect=False,
    ) as connection:
        return await Consumer(connection, "ORDERS", "ship").next(timeout=timeout)
