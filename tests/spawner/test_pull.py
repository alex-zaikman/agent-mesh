"""A pull is granted only for the issuance that was checked against the consumer."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.broker.directory import Directory
from agentmesh.broker.errors import Unconfirmed
from agentmesh.broker.server import local_server
from agentmesh.bus.client import connect
from agentmesh.bus.consumers import Consumer, add_consumer, consumer_view
from agentmesh.bus.errors import Timeout
from agentmesh.bus.streams import Retention, add_stream
from agentmesh.contract.spawn import SpawnContract, Subscription
from agentmesh.spawner.pull import NotGranted, Pulls
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned

_TIMEOUT = 5.0


class TestPull:
    async def test_crossed_subscription_does_not_reload(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned(jetstream=True)) as server:
                directory = Directory(server)
                first = await directory.issue(
                    SpawnContract(
                        "first",
                        listen_to=["orders.created"],
                        durable=True,
                        queue_group="ship",
                    )
                )
                second = await directory.issue(
                    SpawnContract(
                        "second",
                        listen_to=["orders.other"],
                        durable=True,
                        queue_group="ship",
                    )
                )
                operator = directory.operator_credential()
                pulls = Pulls(directory)
                async with _operator(server.url, operator) as connection:
                    await add_stream(
                        connection,
                        "ORDERS",
                        ["orders.>"],
                        retention=Retention.LIMITS,
                        timeout=_TIMEOUT,
                    )
                    await add_consumer(
                        connection,
                        "ORDERS",
                        "ship",
                        "orders.created",
                        timeout=_TIMEOUT,
                    )
                    with pytest.raises(NotGranted):
                        await pulls.authorize(
                            server,
                            connection,
                            first,
                            second.contract.subscriptions[1],
                            "ORDERS",
                            "ship",
                            timeout=_TIMEOUT,
                        )
                async with connect(
                    server.url,
                    user=first.user,
                    password=first.password,
                    inbox_prefix=first.inbox_prefix,
                    reconnect=False,
                ) as connection:
                    await connection.flush()

    async def test_only_a_check_of_the_replacement_receives_its_payload(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned(jetstream=True)) as server:
                directory = Directory(server)
                pulls = Pulls(directory)
                first, second, third, reader, sender = await _workers(directory)
                operator = directory.operator_credential()
                async with _operator(server.url, operator) as connection:
                    await _stream(connection, "orders.created")
                    await pulls.authorize(
                        server,
                        connection,
                        first,
                        _listen(first, "orders.created"),
                        "ORDERS",
                        "ship",
                        timeout=_TIMEOUT,
                    )
                    await pulls.authorize(
                        server,
                        connection,
                        second,
                        _listen(second, "orders.created"),
                        "ORDERS",
                        "ship",
                        timeout=_TIMEOUT,
                    )

                    async def during() -> None:
                        await pulls.begin("ORDERS", "ship")

                    with pytest.raises(NotGranted):
                        await pulls.authorize(
                            server,
                            connection,
                            third,
                            _listen(third, "orders.created"),
                            "ORDERS",
                            "ship",
                            timeout=_TIMEOUT,
                            after_read=during,
                        )
                    with pytest.raises(NotGranted):
                        await pulls.authorize(
                            server,
                            connection,
                            third,
                            _listen(third, "orders.created"),
                            "ORDERS",
                            "ship",
                            timeout=_TIMEOUT,
                        )
                    await pulls.finish(
                        connection, "ORDERS", "ship", "orders.other", timeout=_TIMEOUT
                    )
                    await pulls.authorize(
                        server,
                        connection,
                        reader,
                        _listen(reader, "orders.other"),
                        "ORDERS",
                        "ship",
                        timeout=_TIMEOUT,
                    )
                await _store(server.url, sender, b"next")
                with pytest.raises(Timeout):
                    await _pull(server.url, first, timeout=1)
                with pytest.raises(Timeout):
                    await _pull(server.url, second, timeout=1)
                delivered = await _pull(server.url, reader)
                assert delivered.payload == b"next"

    async def test_unconfirmed_withdrawal_does_not_delete_the_consumer(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned(jetstream=True)) as server:
                directory = Directory(server)
                pulls = Pulls(directory)
                worker, _, _, _, _ = await _workers(directory)
                operator = directory.operator_credential()
                async with _operator(server.url, operator) as connection:
                    await _stream(connection, "orders.created")
                    await pulls.authorize(
                        server,
                        connection,
                        worker,
                        _listen(worker, "orders.created"),
                        "ORDERS",
                        "ship",
                        timeout=_TIMEOUT,
                    )
                    with pytest.raises(Unconfirmed):
                        await pulls.begin("ORDERS", "ship", wait=0)
                    view = await consumer_view(
                        connection, "ORDERS", "ship", timeout=_TIMEOUT
                    )
                    assert view.filters == ("orders.created",)
                    with pytest.raises(NotGranted):
                        await pulls.authorize(
                            server,
                            connection,
                            worker,
                            _listen(worker, "orders.created"),
                            "ORDERS",
                            "ship",
                            timeout=_TIMEOUT,
                        )


def _listen(credential, subject: str) -> Subscription:
    return next(
        item for item in credential.contract.subscriptions if item.subject == subject
    )


async def _workers(directory: Directory):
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


def _operator(url: str, credential):
    return connect(
        url,
        user=credential.user,
        password=credential.password,
        inbox_prefix=credential.inbox_prefix,
        reconnect=False,
    )


async def _stream(connection, subject: str) -> None:
    await add_stream(
        connection,
        "ORDERS",
        ["orders.>"],
        retention=Retention.LIMITS,
        timeout=_TIMEOUT,
    )
    await add_consumer(connection, "ORDERS", "ship", subject, timeout=_TIMEOUT)


async def _store(url: str, sender, payload: bytes) -> None:
    async with connect(
        url,
        user=sender.user,
        password=sender.password,
        inbox_prefix=sender.inbox_prefix,
        reconnect=False,
    ) as connection:
        await connection.publish("orders.other", payload)
        await connection.flush()


async def _pull(url: str, credential, *, timeout: float = _TIMEOUT):
    async with connect(
        url,
        user=credential.user,
        password=credential.password,
        inbox_prefix=credential.inbox_prefix,
        reconnect=False,
    ) as connection:
        return await Consumer(connection, "ORDERS", "ship").next(timeout=timeout)
