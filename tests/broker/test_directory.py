"""Issued users can publish and subscribe only as their contract allows."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from uuid import uuid7

import pytest

from agentmesh.broker.directory import Directory, _Flight
from agentmesh.broker.directory import logger as directory_log
from agentmesh.broker.errors import NotIssued, ReloadRejected, Unconfirmed
from agentmesh.broker.server import RunningServer, ServerLog
from agentmesh.bus.errors import ConnectionFailed
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import CONSUMER_ADVISORIES
from agentmesh.logs.context import ContextFilter, bind_trace, log_identity
from agentmesh.spawner.revocation import NotRevoked, confirm_revoked
from tests.broker.kit import Mesh, mesh_test, stage

_REFUSED = "[Aa]uthorization [Vv]iolation"


async def _finish() -> None:
    return None


async def _reject() -> None:
    raise ReloadRejected("refused")


def _idle_server() -> RunningServer:
    return RunningServer(
        url="nats://127.0.0.1:1",
        port=1,
        pid=1,
        store_dir=None,
        config_path=Path("."),
        ready_timeout=5,
        log=ServerLog(),
    )


class TestDirectory:
    @mesh_test(jetstream=True)
    async def test_consumer_advisories_are_operator_only(self, mesh: Mesh) -> None:
        worker = await mesh.issue(SpawnContract("worker", durable=True))
        for subject in CONSUMER_ADVISORIES:
            async with mesh.signed_in(worker) as agent:
                assert await agent.refused_listen(subject)
        async with mesh.signed_in(mesh.operator) as operator:
            assert await operator.refused_listen("$JS.EVENT.ADVISORY.API")

    async def test_a_watch_that_finishes_as_the_deadline_fires_is_adopted(
        self,
    ) -> None:
        directory = Directory(_idle_server())
        directory._install(SpawnContract("ghost"), "ghost-pass")
        watched = asyncio.create_task(_finish())
        directory._flight = _Flight(directory._known, directory._intended, watched)
        await directory._join(0)
        assert not directory.pending()
        assert directory.credential("ghost").password == "ghost-pass"

    @pytest.mark.parametrize("wait", [0, 1], ids=["deadline", "ordinary"])
    async def test_a_rejected_watch_rolls_back(
        self,
        wait: float,
    ) -> None:
        directory = Directory(_idle_server())
        directory._install(SpawnContract("ghost"), "ghost-pass")
        previous = directory._known
        watched = asyncio.create_task(_reject())
        directory._flight = _Flight(previous, directory._intended, watched)
        with pytest.raises(ReloadRejected):
            await directory._join(wait)
        assert not directory.pending()
        with pytest.raises(NotIssued):
            directory.credential("ghost")

    @mesh_test()
    async def test_allowed_publish_is_delivered_and_a_denied_one_is_not(
        self, mesh: Mesh
    ) -> None:
        sender = await mesh.issue(
            SpawnContract("sender", can_talk_to=["orders.>", "reader"])
        )
        reader = await mesh.issue(
            SpawnContract("reader", listen_to=["orders.>", "billing.charge"])
        )
        async with (
            mesh.signed_in(sender) as publishing,
            mesh.signed_in(reader) as reading,
        ):
            orders = await reading.listen("orders.>")
            billing = await reading.listen("billing.charge")
            inbox = await reading.listen(reading.subject)
            await reading.ready()
            await publishing.say("orders.created", b"created")
            await publishing.caught_up(reading, inbox)
            assert await orders.payload() == b"created"
            await publishing.say("billing.charge", b"nope")
            await publishing.caught_up(reading, inbox)
            assert await billing.pending() == ()

    @mesh_test()
    async def test_an_agent_cannot_subscribe_to_another_agents_inbox(
        self, mesh: Mesh
    ) -> None:
        reader = await mesh.issue(SpawnContract("reader"))
        other = await mesh.issue(SpawnContract("other"))
        async with mesh.signed_in(other) as peeking:
            assert await peeking.refused_listen(f"{reader.inbox_prefix}.>")

    @mesh_test()
    async def test_empty_sender_is_refused_in_the_server_log(self, mesh: Mesh) -> None:
        quiet = await mesh.issue(SpawnContract("quiet"))
        async with mesh.signed_in(quiet) as publishing:
            assert await publishing.refused("agent.other")
            assert await publishing.refused("_INBOX.someone.1")

    @mesh_test()
    async def test_queue_group_is_pinned_and_a_plain_inbox_refuses_queues(
        self, mesh: Mesh
    ) -> None:
        worker = await mesh.issue(
            SpawnContract(
                "worker",
                can_talk_to=["jobs.ship", "worker"],
                listen_to=["jobs.ship"],
                queue_group="workers",
            )
        )
        async with mesh.signed_in(worker) as working:
            queued = await working.listen("jobs.ship", queue="workers")
            plain = await working.listen("jobs.ship")
            other = await working.listen("jobs.ship", queue="other")
            sneaky = await working.listen(working.subject, queue="one.two")
            inbox = await working.listen(working.subject)
            await working.say("jobs.ship", b"job")
            await working.caught_up(working, inbox)
            assert await queued.payload() == b"job"
            assert await plain.pending() == ()
            assert await other.pending() == ()
            assert await sneaky.pending() == ()

    @mesh_test()
    async def test_two_plain_inbox_subscriptions_each_receive_a_copy(
        self, mesh: Mesh
    ) -> None:
        reader = await mesh.issue(SpawnContract("reader"))
        sender = await mesh.issue(SpawnContract("sender", can_talk_to=["reader"]))
        async with (
            mesh.signed_in(reader) as first,
            mesh.signed_in(reader) as second,
            mesh.signed_in(sender) as publishing,
        ):
            one = await first.listen(first.subject)
            two = await second.listen(second.subject)
            await first.ready()
            await second.ready()
            await publishing.say(first.subject, b"copy")
            assert await one.payload() == b"copy"
            assert await two.payload() == b"copy"

    @mesh_test()
    async def test_overlapping_group_still_delivers_the_plain_inbox(
        self, mesh: Mesh
    ) -> None:
        reader = await mesh.issue(
            SpawnContract("reader", listen_to=["agent.>"], queue_group="workers")
        )
        sender = await mesh.issue(SpawnContract("sender", can_talk_to=["*"]))
        async with (
            mesh.signed_in(reader) as reading,
            mesh.signed_in(sender) as publishing,
        ):
            inbox = await reading.listen(reading.subject)
            grouped = await reading.listen("agent.>", queue="workers")
            plain = await reading.listen("agent.>")
            await reading.ready()
            await publishing.say(reading.subject, b"mine")
            await publishing.say("agent.peer", b"peer")
            await publishing.flush()
            assert await inbox.payload() == b"mine"
            assert await grouped.payload() == b"peer"
            assert await grouped.pending() == ()
            assert await plain.pending() == ()

    @mesh_test()
    async def test_reissue_with_the_retired_password_cannot_log_in(
        self, mesh: Mesh
    ) -> None:
        first = await mesh.issue(
            SpawnContract("agent", can_talk_to=["news"]), password="same"
        )
        with pytest.raises(NotIssued):
            await mesh.issue(
                SpawnContract("agent", can_talk_to=["news"]), password="same"
            )
        await mesh.revoke(first)
        with pytest.raises(NotIssued):
            await mesh.issue(
                SpawnContract("agent", can_talk_to=["news"]), password="same"
            )
        with pytest.raises(ConnectionFailed, match=_REFUSED):
            async with mesh.accepted(first):
                pass
        renewed = await mesh.issue(
            SpawnContract("agent", can_talk_to=["news"]), password="fresh"
        )
        async with mesh.accepted(renewed):
            pass
        with pytest.raises(ConnectionFailed, match=_REFUSED):
            async with mesh.accepted(first):
                pass

    @mesh_test()
    async def test_late_reload_then_revoke_is_an_authorization_refusal(
        self, mesh: Mesh
    ) -> None:
        survivor = await mesh.issue(SpawnContract("survivor", can_talk_to=["news"]))
        retired = await mesh.issue(
            SpawnContract("retired", can_talk_to=["news"]), password="old"
        )
        with pytest.raises(NotRevoked):
            await confirm_revoked(mesh.server, retired, survivor)
        with pytest.raises(Unconfirmed):
            await mesh.issue(
                SpawnContract("extra", can_talk_to=["news"]), password="extra", wait=0
            )
        await mesh.revoke(retired)
        await confirm_revoked(mesh.server, retired, survivor)

    @mesh_test()
    async def test_unconfirmed_issue_returns_a_credential_that_can_revoke(
        self, mesh: Mesh
    ) -> None:
        survivor = await mesh.issue(SpawnContract("survivor", can_talk_to=["news"]))
        with pytest.raises(Unconfirmed) as raised:
            await mesh.issue(
                SpawnContract("ghost", can_talk_to=["news"]),
                password="ghost-pass",
                wait=0,
            )
        ghost = raised.value.credential
        assert mesh.directory.credential("ghost") == ghost
        await mesh.revoke(ghost)
        await confirm_revoked(mesh.server, ghost, survivor)

    @mesh_test()
    async def test_cancelling_an_issue_keeps_the_user_for_revoke(
        self, mesh: Mesh
    ) -> None:
        survivor = await mesh.issue(SpawnContract("survivor", can_talk_to=["news"]))
        issuing = asyncio.create_task(
            mesh.issue(
                SpawnContract("ghost", can_talk_to=["news"]), password="ghost-pass"
            )
        )
        await asyncio.sleep(0)
        assert mesh.directory.pending()
        issuing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await issuing
        ghost = mesh.directory.credential("ghost")
        await mesh.revoke(ghost)
        await confirm_revoked(mesh.server, ghost, survivor)

    @mesh_test()
    async def test_revoke_retry_after_timeout_reaches_the_authorization_check(
        self, mesh: Mesh
    ) -> None:
        survivor = await mesh.issue(SpawnContract("survivor", can_talk_to=["news"]))
        retired = await mesh.issue(SpawnContract("retired", can_talk_to=["news"]))
        with pytest.raises(Unconfirmed):
            await mesh.revoke(retired, wait=0)
        await mesh.revoke(retired)
        await confirm_revoked(mesh.server, retired, survivor)

    @mesh_test()
    async def test_credential_check_excludes_a_concurrent_reload(
        self, mesh: Mesh
    ) -> None:
        first = await mesh.issue(SpawnContract("first"))
        second = await mesh.issue(SpawnContract("second"))
        await mesh.revoke(first)
        async with asyncio.TaskGroup() as group, mesh.directory.stable():
            pending = group.create_task(mesh.revoke(second), eager_start=True)
            await confirm_revoked(mesh.server, first, mesh.operator)
            assert not pending.done()
            assert mesh.directory.credential("second") == second
        await confirm_revoked(mesh.server, second, mesh.operator)

    @mesh_test()
    async def test_open_server_accepts_an_anonymous_connection(
        self, mesh: Mesh
    ) -> None:
        async with mesh.accepted():
            pass

    @mesh_test()
    async def test_anonymous_connect_fails_after_the_last_agent_is_revoked(
        self, mesh: Mesh
    ) -> None:
        only = await mesh.issue(SpawnContract("only", can_talk_to=["news"]))
        survivor = await mesh.issue(SpawnContract("survivor", can_talk_to=["news"]))
        await mesh.revoke(only)
        await mesh.revoke(survivor)
        with pytest.raises(ConnectionFailed, match=_REFUSED):
            async with mesh.accepted():
                pass
        async with mesh.accepted(mesh.operator):
            pass

    async def test_reload_watch_preserves_the_origin_after_a_timeout(
        self,
        caplog: pytest.LogCaptureFixture,
        request: pytest.FixtureRequest,
    ) -> None:
        caplog.set_level(logging.INFO, logger=directory_log.name)
        filter_ = ContextFilter()
        caplog.handler.addFilter(filter_)
        request.addfinalizer(lambda: caplog.handler.removeFilter(filter_))
        origin = uuid7()
        async with stage() as mesh:
            with (
                bind_trace(origin),
                log_identity(operation_id="originating-issue"),
                pytest.raises(Unconfirmed),
            ):
                await mesh.issue(SpawnContract("late"), wait=0)
            await mesh.directory.settle()
        records = [
            record for record in caplog.records if record.name == directory_log.name
        ]
        assert [(item.msg, item.trace_id, item.operation_id) for item in records] == [
            ("Broker credential reload confirmed", origin.hex, "originating-issue"),
        ]
