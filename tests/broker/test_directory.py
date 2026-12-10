"""Issued users can publish and subscribe only as their contract allows."""

from __future__ import annotations

import asyncio

import pytest

from agentmesh.broker.directory import Directory
from agentmesh.broker.errors import NotIssued, Unconfirmed
from agentmesh.broker.server import local_server
from agentmesh.bus.client import connect
from agentmesh.bus.errors import ConnectionFailed, Timeout
from agentmesh.contract.spawn import SpawnContract
from agentmesh.spawner.pull import confirm_revoked
from tests.broker.kit import publish_violation
from tests.toolkit.clients import carried
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned

_MARK = b"mark"


class TestDirectory:
    async def test_allowed_publish_is_delivered_and_a_denied_one_is_not(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                sender = await directory.issue(
                    SpawnContract("sender", can_talk_to=["orders.>", "reader"])
                )
                reader = await directory.issue(
                    SpawnContract("reader", listen_to=["orders.>", "billing.charge"])
                )
                async with (
                    connect(
                        server.url,
                        user=sender.user,
                        password=sender.password,
                        inbox_prefix=sender.inbox_prefix,
                        reconnect=False,
                    ) as publishing,
                    connect(
                        server.url,
                        user=reader.user,
                        password=reader.password,
                        inbox_prefix=reader.inbox_prefix,
                        reconnect=False,
                    ) as reading,
                ):
                    orders = await reading.subscribe("orders.>")
                    billing = await reading.subscribe("billing.charge")
                    inbox = await reading.subscribe(reader.contract.subject)
                    await reading.flush()
                    await publishing.publish("orders.created", b"created")
                    await publishing.publish(reader.contract.subject, _MARK)
                    delivered = await carried(inbox, _MARK, timeout=HUNG_TEST_GUARD)
                    assert delivered == ()
                    created = await orders.next(timeout=HUNG_TEST_GUARD)
                    assert created.payload == b"created"
                    await publishing.publish("billing.charge", b"nope")
                    await publishing.publish(reader.contract.subject, _MARK)
                    assert await carried(inbox, _MARK, timeout=HUNG_TEST_GUARD) == ()
                    with pytest.raises(Timeout):
                        await billing.next(timeout=0)

    async def test_empty_sender_is_refused_in_the_server_log(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                quiet = await directory.issue(SpawnContract("quiet"))
                async with connect(
                    server.url,
                    user=quiet.user,
                    password=quiet.password,
                    inbox_prefix=quiet.inbox_prefix,
                    reconnect=False,
                ) as publishing:
                    start = server.log.mark()
                    await publishing.publish("agent.other", b"nope")
                    await publishing.flush()
                    assert publish_violation(server.log, start, "agent.other")
                    start = server.log.mark()
                    await publishing.publish("_INBOX.someone.1", b"nope")
                    await publishing.flush()
                    assert publish_violation(server.log, start, "_INBOX.someone.1")

    async def test_queue_group_is_pinned_and_a_plain_inbox_refuses_queues(
        self,
    ) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                worker = await directory.issue(
                    SpawnContract(
                        "worker",
                        can_talk_to=["jobs.ship", "worker"],
                        listen_to=["jobs.ship"],
                        queue_group="workers",
                    )
                )
                async with connect(
                    server.url,
                    user=worker.user,
                    password=worker.password,
                    inbox_prefix=worker.inbox_prefix,
                    reconnect=False,
                ) as connection:
                    queued = await connection.subscribe("jobs.ship", queue="workers")
                    plain = await connection.subscribe("jobs.ship")
                    other = await connection.subscribe("jobs.ship", queue="other")
                    sneaky = await connection.subscribe(
                        worker.contract.subject, queue="one.two"
                    )
                    inbox = await connection.subscribe(worker.contract.subject)
                    await connection.publish("jobs.ship", b"job")
                    await connection.publish(worker.contract.subject, _MARK)
                    assert await carried(inbox, _MARK, timeout=HUNG_TEST_GUARD) == ()
                    assert (
                        await queued.next(timeout=HUNG_TEST_GUARD)
                    ).payload == b"job"
                    with pytest.raises(Timeout):
                        await plain.next(timeout=0)
                    with pytest.raises(Timeout):
                        await other.next(timeout=0)
                    with pytest.raises(Timeout):
                        await sneaky.next(timeout=0)

    async def test_two_plain_inbox_subscriptions_each_receive_a_copy(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                reader = await directory.issue(SpawnContract("reader"))
                sender = await directory.issue(
                    SpawnContract("sender", can_talk_to=["reader"])
                )
                async with (
                    connect(
                        server.url,
                        user=reader.user,
                        password=reader.password,
                        inbox_prefix=reader.inbox_prefix,
                        reconnect=False,
                    ) as first,
                    connect(
                        server.url,
                        user=reader.user,
                        password=reader.password,
                        inbox_prefix=reader.inbox_prefix,
                        reconnect=False,
                    ) as second,
                    connect(
                        server.url,
                        user=sender.user,
                        password=sender.password,
                        inbox_prefix=sender.inbox_prefix,
                        reconnect=False,
                    ) as publishing,
                ):
                    one = await first.subscribe(reader.contract.subject)
                    two = await second.subscribe(reader.contract.subject)
                    await first.flush()
                    await second.flush()
                    await publishing.publish(reader.contract.subject, b"copy")
                    assert (await one.next(timeout=HUNG_TEST_GUARD)).payload == b"copy"
                    assert (await two.next(timeout=HUNG_TEST_GUARD)).payload == b"copy"

    async def test_overlapping_group_still_delivers_the_plain_inbox(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                reader = await directory.issue(
                    SpawnContract(
                        "reader",
                        listen_to=["agent.>"],
                        queue_group="workers",
                    )
                )
                sender = await directory.issue(
                    SpawnContract("sender", can_talk_to=["*"])
                )
                async with (
                    connect(
                        server.url,
                        user=reader.user,
                        password=reader.password,
                        inbox_prefix=reader.inbox_prefix,
                        reconnect=False,
                    ) as reading,
                    connect(
                        server.url,
                        user=sender.user,
                        password=sender.password,
                        inbox_prefix=sender.inbox_prefix,
                        reconnect=False,
                    ) as publishing,
                ):
                    inbox = await reading.subscribe(reader.contract.subject)
                    grouped = await reading.subscribe("agent.>", queue="workers")
                    plain = await reading.subscribe("agent.>")
                    await reading.flush()
                    await publishing.publish(reader.contract.subject, b"mine")
                    await publishing.publish("agent.peer", b"peer")
                    await publishing.flush()
                    assert (
                        await inbox.next(timeout=HUNG_TEST_GUARD)
                    ).payload == b"mine"
                    first_payload = (
                        await grouped.next(timeout=HUNG_TEST_GUARD)
                    ).payload
                    with pytest.raises(Timeout):
                        await grouped.next(timeout=0)
                    assert first_payload == b"peer"
                    with pytest.raises(Timeout):
                        await plain.next(timeout=0)

    async def test_reissue_with_the_retired_password_cannot_log_in(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                first = await directory.issue(
                    SpawnContract("agent", can_talk_to=["news"]), password="same"
                )
                with pytest.raises(NotIssued):
                    await directory.issue(
                        SpawnContract("agent", can_talk_to=["news"]), password="same"
                    )
                await directory.revoke(first)
                with pytest.raises(NotIssued):
                    await directory.issue(
                        SpawnContract("agent", can_talk_to=["news"]), password="same"
                    )
                with pytest.raises(
                    ConnectionFailed, match="[Aa]uthorization [Vv]iolation"
                ):
                    async with connect(
                        server.url, user="agent", password="same", reconnect=False
                    ):
                        pass
                renewed = await directory.issue(
                    SpawnContract("agent", can_talk_to=["news"]), password="fresh"
                )
                async with connect(
                    server.url,
                    user=renewed.user,
                    password="fresh",
                    inbox_prefix=renewed.inbox_prefix,
                    reconnect=False,
                ) as connection:
                    await connection.flush()
                with pytest.raises(
                    ConnectionFailed, match="[Aa]uthorization [Vv]iolation"
                ):
                    async with connect(
                        server.url, user="agent", password="same", reconnect=False
                    ):
                        pass

    async def test_late_reload_then_revoke_is_an_authorization_refusal(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                survivor = await directory.issue(
                    SpawnContract("survivor", can_talk_to=["news"])
                )
                retired = await directory.issue(
                    SpawnContract("retired", can_talk_to=["news"]), password="old"
                )
                with pytest.raises(Unconfirmed):
                    await confirm_revoked(server, retired, survivor)
                with pytest.raises(Unconfirmed):
                    await directory.issue(
                        SpawnContract("extra", can_talk_to=["news"]),
                        password="extra",
                        wait=0,
                    )
                await directory.revoke(retired)
                await confirm_revoked(server, retired, survivor)

    async def test_unconfirmed_issue_returns_a_credential_that_can_revoke(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                survivor = await directory.issue(
                    SpawnContract("survivor", can_talk_to=["news"])
                )
                with pytest.raises(Unconfirmed) as raised:
                    await directory.issue(
                        SpawnContract("ghost", can_talk_to=["news"]),
                        password="ghost-pass",
                        wait=0,
                    )
                ghost = raised.value.credential
                assert directory.credential("ghost") == ghost
                await directory.revoke(ghost)
                await confirm_revoked(server, ghost, survivor)

    async def test_revoke_retry_after_timeout_reaches_the_authorization_check(
        self,
    ) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                survivor = await directory.issue(
                    SpawnContract("survivor", can_talk_to=["news"])
                )
                retired = await directory.issue(
                    SpawnContract("retired", can_talk_to=["news"])
                )
                with pytest.raises(Unconfirmed):
                    await directory.revoke(retired, wait=0)
                await directory.revoke(retired)
                await confirm_revoked(server, retired, survivor)

    async def test_open_server_accepts_an_anonymous_connection(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:  # noqa: SIM117
                async with connect(server.url, reconnect=False) as connection:
                    await connection.flush()

    async def test_anonymous_connect_fails_after_the_last_agent_is_revoked(
        self,
    ) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                directory = Directory(server)
                only = await directory.issue(
                    SpawnContract("only", can_talk_to=["news"])
                )
                survivor = await directory.issue(
                    SpawnContract("survivor", can_talk_to=["news"])
                )
                await directory.revoke(only)
                await directory.revoke(survivor)
                with pytest.raises(
                    ConnectionFailed, match="[Aa]uthorization [Vv]iolation"
                ):
                    async with connect(server.url, reconnect=False):
                        pass
                operator = directory.operator_credential()
                async with connect(
                    server.url,
                    user=operator.user,
                    password=operator.password,
                    inbox_prefix=operator.inbox_prefix,
                    reconnect=False,
                ) as connection:
                    await connection.flush()
