"""Run independent task guards against a real file-backed broker."""

from __future__ import annotations

import asyncio
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from uuid import uuid7

import pytest

from tachles.broker.directory import task_authorization
from tachles.broker.ownership import initialize_identity, mesh_identity
from tachles.broker.server import HOST, RunningServer, mesh_server
from tachles.bus.client import _jetstream, connect
from tachles.bus.errors import ConnectionFailed, PayloadTooLarge
from tachles.bus.history import TaskStream, provision
from tachles.contract.subjects import TaskSubjects
from tachles.sidecar.entries import Admit
from tachles.sidecar.retained import History, Unavailable
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.conversations import WORKER, incoming, opening
from tests.toolkit.history import (
    HISTORY_BYTES,
    append_broken_opening,
    credential,
    first_claim,
    published,
    signed_in,
)
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.streams import OpenJetStream

ACK_TIMEOUT = 0.3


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
            await provision(left.stream, HISTORY_BYTES)
            assert await left.lookup(key) is await right.lookup(key) is None
            winners = await asyncio.gather(
                *(h.submit(key, None, first) for h in (left, right))
            )
            assert sorted(winners) == [False, True]
            current = await right.lookup(key)
            assert current and current.task == first.create(key)
            fact = published(message)
            assert await right.submit(key, current, fact)
            ready = await left.lookup(key)
            assert ready
            admission = Admit.decide(
                ready.task,
                incoming(message),
                ready.task.sends[fact.key],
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

    @pytest.mark.parametrize(
        ("capacity", "outcome", "position"),
        [
            (HISTORY_BYTES, nullcontext(), 2),
            (512, pytest.raises(Unavailable, match="unconfirmed"), 1),
        ],
    )
    async def test_lost_ack_requires_retained_evidence(
        self,
        jetstream_server: RunningServer,
        capacity: int,
        outcome: AbstractContextManager[object],
        position: int,
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            await provision(history.stream, capacity)
            relay.drop_publish = f"HPUB {subjects.task(message.task_id)} ".encode()
            with outcome:
                assert await history.submit(message.task_id, None, first)
                assert not await history.submit(message.task_id, None, first)
            assert relay.drop_publish is None
            assert await history.stream.position() == position

    async def test_lost_conflict_after_successor_never_transfers_ownership(
        self, jetstream_server: RunningServer, jetstream: OpenJetStream
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        key = message.task_id
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
            jetstream() as direct,
        ):
            loser = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            winner = History(TaskStream(direct, subjects, HUNG_TEST_GUARD))
            await provision(winner.stream, HISTORY_BYTES)
            assert await loser.lookup(key) is None
            assert await winner.submit(key, None, first)
            assert await winner.submit(
                key, await winner.lookup(key), published(message)
            )
            relay.drop_publish = f"HPUB {subjects.task(key)} ".encode()
            assert not await loser.submit(key, None, first)
            assert relay.drop_publish is None
            assert await loser.lookup(key) == await winner.lookup(key)
            assert await winner.stream.position() == 3

    async def test_rollback_after_append_blocks_unrelated_claims(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            guard = History(stream)
            first, message = first_claim(opening())
            assert await guard.submit(message.task_id, None, first)
            await _jetstream(conn, HUNG_TEST_GUARD).delete_stream(
                stream.subjects.stream
            )
            await provision(stream, HISTORY_BYTES)
            fresh, another = first_claim(opening())
            with pytest.raises(Unavailable):
                await guard.submit(another.task_id, None, fresh)
            with pytest.raises(Unavailable):
                await guard.lookup(message.task_id)
            assert await stream.position() == 1

    async def test_oversized_opening_leaves_the_subject_empty(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            first, message = first_claim(opening())
            with pytest.raises(PayloadTooLarge):
                await stream.append(message.task_id, 0, bytes(conn.max_payload))
            assert await stream.position() == 1
            assert await History(stream).submit(message.task_id, None, first)

    async def test_broken_replay_blocks_cached_reads_and_fresh_claims(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            valid, original = first_claim(opening())
            assert await History(stream).submit(original.task_id, None, valid)
            warm = History(stream)
            assert await warm.lookup(original.task_id)
            broken = await append_broken_opening(stream)
            fresh, another = first_claim(opening())
            for reader in (warm, History(stream)):
                with pytest.raises(Unavailable):
                    await reader.lookup(broken)
                with pytest.raises(Unavailable):
                    await reader.lookup(original.task_id)
                with pytest.raises(Unavailable):
                    await reader.submit(another.task_id, None, fresh)
            with pytest.raises(Unavailable):
                await History(stream).submit(another.task_id, None, fresh)
            assert await stream.position() == 3

    async def test_inflight_claim_cannot_win_after_invalid_replay(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            guard = History(stream)
            await guard.refresh()
            broken = await append_broken_opening(stream)
            fresh, another = first_claim(opening())
            lookup = asyncio.create_task(guard.lookup(broken))
            claim = asyncio.create_task(guard.submit(another.task_id, None, fresh))
            order = [job async for job in asyncio.as_completed((lookup, claim))]
            assert isinstance(lookup.exception(), Unavailable)
            # The broker can accept a claim before the guard detects corruption.
            assert isinstance(claim.exception(), Unavailable) or (
                order == [claim, lookup] and claim.result()
            )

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
                await provision(
                    TaskStream(conn, subjects, HUNG_TEST_GUARD), HISTORY_BYTES
                )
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
