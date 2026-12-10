"""A pull is granted only for the issuance that was checked against the consumer."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.broker.directory import Directory
from agentmesh.broker.errors import Unconfirmed
from agentmesh.broker.server import local_server
from agentmesh.bus.client import connect
from agentmesh.bus.consumers import add_consumer, consumer_view
from agentmesh.bus.errors import Timeout
from agentmesh.bus.streams import Retention, add_stream
from agentmesh.contract.spawn import SpawnContract
from agentmesh.spawner.pull import NotGranted, Pulls
from tests.spawner.kit import TIMEOUT, as_operator, listen, pull, store, stream, workers
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned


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
                async with as_operator(server.url, operator) as connection:
                    await add_stream(
                        connection,
                        "ORDERS",
                        ["orders.>"],
                        retention=Retention.LIMITS,
                        timeout=TIMEOUT,
                    )
                    await add_consumer(
                        connection,
                        "ORDERS",
                        "ship",
                        "orders.created",
                        timeout=TIMEOUT,
                    )
                    with pytest.raises(NotGranted):
                        await pulls.authorize(
                            server,
                            connection,
                            first,
                            second.contract.subscriptions[1],
                            "ORDERS",
                            "ship",
                            timeout=TIMEOUT,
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
                first, second, third, reader, sender = await workers(directory)
                operator = directory.operator_credential()
                async with as_operator(server.url, operator) as connection:
                    await stream(connection, "orders.created")
                    await pulls.authorize(
                        server,
                        connection,
                        first,
                        listen(first, "orders.created"),
                        "ORDERS",
                        "ship",
                        timeout=TIMEOUT,
                    )
                    await pulls.authorize(
                        server,
                        connection,
                        second,
                        listen(second, "orders.created"),
                        "ORDERS",
                        "ship",
                        timeout=TIMEOUT,
                    )

                    async def during() -> None:
                        await pulls.begin("ORDERS", "ship")

                    with pytest.raises(NotGranted):
                        await pulls.authorize(
                            server,
                            connection,
                            third,
                            listen(third, "orders.created"),
                            "ORDERS",
                            "ship",
                            timeout=TIMEOUT,
                            after_read=during,
                        )
                    with pytest.raises(NotGranted):
                        await pulls.authorize(
                            server,
                            connection,
                            third,
                            listen(third, "orders.created"),
                            "ORDERS",
                            "ship",
                            timeout=TIMEOUT,
                        )
                    await pulls.finish(
                        connection, "ORDERS", "ship", "orders.other", timeout=TIMEOUT
                    )
                    await pulls.authorize(
                        server,
                        connection,
                        reader,
                        listen(reader, "orders.other"),
                        "ORDERS",
                        "ship",
                        timeout=TIMEOUT,
                    )
                await store(server.url, sender, b"next")
                with pytest.raises(Timeout):
                    await pull(server.url, first, timeout=1)
                with pytest.raises(Timeout):
                    await pull(server.url, second, timeout=1)
                delivered = await pull(server.url, reader)
                assert delivered.payload == b"next"

    async def test_unconfirmed_withdrawal_does_not_delete_the_consumer(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned(jetstream=True)) as server:
                directory = Directory(server)
                pulls = Pulls(directory)
                worker, _, _, _, _ = await workers(directory)
                operator = directory.operator_credential()
                async with as_operator(server.url, operator) as connection:
                    await stream(connection, "orders.created")
                    await pulls.authorize(
                        server,
                        connection,
                        worker,
                        listen(worker, "orders.created"),
                        "ORDERS",
                        "ship",
                        timeout=TIMEOUT,
                    )
                    with pytest.raises(Unconfirmed):
                        await pulls.begin("ORDERS", "ship", wait=0)
                    view = await consumer_view(
                        connection, "ORDERS", "ship", timeout=TIMEOUT
                    )
                    assert view.filters == ("orders.created",)
                    with pytest.raises(NotGranted):
                        await pulls.authorize(
                            server,
                            connection,
                            worker,
                            listen(worker, "orders.created"),
                            "ORDERS",
                            "ship",
                            timeout=TIMEOUT,
                        )
