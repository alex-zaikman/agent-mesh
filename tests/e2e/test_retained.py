"""Run independent task guards against a real file-backed broker."""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid7

import pytest

from tachles.broker.directory import task_authorization
from tachles.broker.ownership import initialize_identity, mesh_identity
from tachles.broker.server import HOST, RunningServer, mesh_server
from tachles.bus.client import connect
from tachles.bus.errors import ConnectionFailed, PayloadTooLarge
from tachles.bus.history import TaskStream, provision
from tachles.contract.subjects import TaskSubjects
from tachles.sidecar.entries import Admit, Published
from tachles.sidecar.retained import History, Unavailable, Write
from tachles.sidecar.state import operation_key
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.conversations import WORKER, incoming, opening
from tests.toolkit.history import credential, first_claim, signed_in
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.streams import OpenJetStream


class TestRetained:
    async def test_atomic_opening_and_branch_survive_all_clients_exiting(
        self, jetstream: OpenJetStream
    ) -> None:
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening(), uuid7())
        key = message.task_id
        async with jetstream() as a, jetstream() as b:
            left = History(TaskStream(a, subjects, HUNG_TEST_GUARD))
            right = History(TaskStream(b, subjects, HUNG_TEST_GUARD))
            await provision(left.stream, 65536)
            assert await left.lookup(key) is await right.lookup(key) is None
            winners = await asyncio.gather(
                *(h.submit(key, None, first) for h in (left, right))
            )
            assert sorted(winners) == [False, True]
            current = await right.lookup(key)
            assert current and current.task == first.create(key)
            sender = operation_key(message.sender, key)
            assert await right.submit(
                key, current, Published(key=sender, message=message.id, refused=False)
            )
            ready = await left.lookup(key)
            assert ready
            admission = Admit.decide(
                ready.task,
                incoming(message),
                ready.task.sends[sender],
                WORKER.name,
                uuid7(),
            )
            assert await left.submit(key, ready, admission)
            final = await right.branch(admission.delivery.branch)
            assert final.task.turn_usage == (1, final.task.budget.turns)
        async with jetstream() as fresh:
            restart = History(TaskStream(fresh, subjects, HUNG_TEST_GUARD))
            assert await restart.branch(admission.delivery.branch) == final
            assert not await restart.submit(key, None, first)

    async def test_only_live_writer_rediscovers_its_lost_ack(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
        ):
            history = History(TaskStream(conn, subjects, 0.3))
            await provision(history.stream, 65536)
            relay.drop_publish = f"HPUB {subjects.task(message.task_id)} ".encode()
            assert await history.submit(message.task_id, None, first)
            assert relay.drop_publish is None
            assert await history.stream.position() == 2
            assert not await history.submit(message.task_id, None, first)

    async def test_corrupt_predecessor_and_oversized_opening_cannot_grant_work(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, 65536)
            first, message = first_claim(opening())
            with pytest.raises(PayloadTooLarge):
                await stream.append(message.task_id, 0, bytes(conn.max_payload))
            assert await stream.position() == 1
            broken = Write(
                task_id=message.task_id, previous=1, write_id=uuid7(), event=first
            )
            await stream.append(message.task_id, 0, broken.model_dump_json().encode())
            with pytest.raises(Unavailable):
                await History(stream).lookup(message.task_id)

    async def test_authenticated_restart_rebuilds_from_broker_only(
        self, tmp_path: Path
    ) -> None:
        store = tmp_path / "broker"
        subjects = TaskSubjects(initialize_identity(store))
        config = pinned(jetstream=True, store_dir=store)
        operator, guard = credential("operator"), credential("guard")
        users = task_authorization(subjects, operator, (guard,))
        first, message = first_claim(opening())
        async with mesh_server(config, users, managed=True) as server:
            async with signed_in(server, operator) as conn:
                await provision(TaskStream(conn, subjects, HUNG_TEST_GUARD), 65536)
            async with signed_in(server, guard) as conn:
                history = History(TaskStream(conn, subjects, HUNG_TEST_GUARD))
                assert await history.submit(message.task_id, None, first)
                mark = server.log.mark()
                await conn.publish(f"$JS.API.STREAM.DELETE.{subjects.stream}")
                await conn.flush()
                assert await server.log.until(
                    mark, ("Publish Violation",), timeout=HUNG_TEST_GUARD
                )
        restored = TaskSubjects(mesh_identity(store))
        async with mesh_server(config, users, managed=True) as server:
            with pytest.raises(ConnectionFailed):
                async with signed_in(server, credential("guard")):
                    pytest.fail("wrong credential accepted")
            async with signed_in(server, guard) as conn:
                fresh = History(TaskStream(conn, restored, HUNG_TEST_GUARD))
                result = await fresh.lookup(message.task_id)
                assert result and result.task == first.create(message.task_id)
