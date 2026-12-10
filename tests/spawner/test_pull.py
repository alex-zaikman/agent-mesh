"""A pull is granted only for the issuance that was checked against the consumer."""

from __future__ import annotations

import pytest

from agentmesh.broker.directory import Credential
from agentmesh.broker.errors import NotIssued, Unconfirmed
from agentmesh.bus.consumers import consumer_view
from agentmesh.bus.errors import Timeout
from agentmesh.contract.spawn import SpawnContract
from agentmesh.spawner.pull import NotGranted, Pulls
from tests.broker.kit import Mesh, mesh_test
from tests.spawner.kit import TIMEOUT, allow, pull, store, stream, workers


class TestPull:
    @mesh_test(jetstream=True)
    async def test_crossed_subscription_does_not_reload(self, mesh: Mesh) -> None:
        first = await mesh.issue(
            SpawnContract(
                "first",
                listen_to=["orders.created"],
                durable=True,
                queue_group="ship",
            )
        )
        second = await mesh.issue(
            SpawnContract(
                "second",
                listen_to=["orders.other"],
                durable=True,
                queue_group="ship",
            )
        )
        pulls = Pulls(mesh.directory)
        async with mesh.accepted(mesh.operator) as connection:
            await stream(connection, "orders.created")
            start = mesh.mark()
            with pytest.raises(NotGranted):
                await allow(pulls, connection, first, "orders.other", heard_by=second)
            assert not mesh.reloaded(start)
        async with mesh.accepted(first):
            pass

    @mesh_test(jetstream=True)
    async def test_only_a_check_of_the_replacement_receives_its_payload(
        self, mesh: Mesh
    ) -> None:
        pulls = Pulls(mesh.directory)
        first, second, third, reader, sender = await workers(mesh.directory)
        async with mesh.accepted(mesh.operator) as connection:
            await stream(connection, "orders.created")
            await allow(pulls, connection, first, "orders.created")
            await allow(pulls, connection, second, "orders.created")

            async def during() -> None:
                await pulls.begin("ORDERS", "ship")

            with pytest.raises(NotGranted):
                await allow(
                    pulls, connection, third, "orders.created", after_read=during
                )
            with pytest.raises(NotGranted):
                await allow(pulls, connection, third, "orders.created")
            await pulls.finish(
                connection, "ORDERS", "ship", "orders.other", timeout=TIMEOUT
            )
            await allow(pulls, connection, reader, "orders.other")
        await store(mesh.server.url, sender, b"next")
        for earlier in (first, second):
            start = mesh.mark()
            with pytest.raises(Timeout):
                await pull(mesh.server.url, earlier, timeout=TIMEOUT)
            assert mesh.violation(start, "$JS.API.CONSUMER.MSG.NEXT.ORDERS.ship")
        delivered = await pull(mesh.server.url, reader)
        assert delivered.payload == b"next"

    @mesh_test(jetstream=True)
    async def test_unconfirmed_withdrawal_does_not_delete_the_consumer(
        self, mesh: Mesh
    ) -> None:
        pulls = Pulls(mesh.directory)
        worker, _, _, _, _ = await workers(mesh.directory)
        async with mesh.accepted(mesh.operator) as connection:
            await stream(connection, "orders.created")
            await allow(pulls, connection, worker, "orders.created")
            forged = Credential(
                user=worker.user,
                password=worker.password,
                inbox_prefix=worker.inbox_prefix,
                generation=worker.generation,
                contract=SpawnContract(
                    worker.user,
                    can_talk_to=["news"],
                    listen_to=["orders.created"],
                    durable=True,
                    queue_group="ship",
                ),
            )
            with pytest.raises(NotIssued) as raised:
                await allow(pulls, connection, forged, "orders.created")
            # NotGranted subclasses NotIssued, so only the exact type says the
            # directory refused this credential.
            assert type(raised.value) is NotIssued
            with pytest.raises(Unconfirmed):
                await pulls.begin("ORDERS", "ship", wait=0)
            with pytest.raises(NotGranted):
                await pulls.finish(
                    connection, "ORDERS", "ship", "orders.other", timeout=TIMEOUT
                )
            view = await consumer_view(connection, "ORDERS", "ship", timeout=TIMEOUT)
            assert view.filters == ("orders.created",)
            with pytest.raises(NotGranted):
                await allow(pulls, connection, worker, "orders.created")
