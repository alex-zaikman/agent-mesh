"""Run independent task guards against a real file-backed broker."""

from __future__ import annotations

import asyncio
from pathlib import Path
from uuid import uuid7

import pytest

from tachles.broker.directory import task_authorization
from tachles.broker.ownership import (
    activate_generation,
    active_identity,
    initialize_identity,
    issue_identity,
    retire_identity,
)
from tachles.broker.server import HOST, RunningServer, mesh_server
from tachles.bus.client import _jetstream, connect
from tachles.bus.errors import (
    ConnectionFailed,
    PayloadTooLarge,
    Rejected,
    StreamFull,
    Timeout,
)
from tachles.bus.history import TaskStream, provision, reopen
from tachles.contract.subjects import TaskSubjects, agent_subject
from tachles.sidecar.entries import Admit
from tachles.sidecar.retained import History, Unavailable, Write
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

    async def test_lost_ack_returns_true_when_the_opening_is_retained(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            await provision(history.stream, HISTORY_BYTES)
            relay.drop_publish = f"HPUB {subjects.task(message.task_id)} ".encode()
            assert await history.submit(message.task_id, None, first)
            assert not await history.submit(message.task_id, None, first)
            assert relay.drop_publish is None
            assert await history.stream.position() == 2

    async def test_lost_ack_leaves_an_unconfirmed_full_stream_unavailable(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            await provision(history.stream, 512)
            relay.drop_publish = f"HPUB {subjects.task(message.task_id)} ".encode()
            with pytest.raises(Unavailable, match="unconfirmed"):
                await history.submit(message.task_id, None, first)
            assert relay.drop_publish is None
            assert await history.stream.position() == 1

    async def test_delayed_ack_still_returns_true_to_the_live_submitter(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_publish_ack = True
            relay.release.clear()
            submit = asyncio.create_task(history.submit(message.task_id, None, first))
            await relay.held.wait()
            assert await submit
            relay.release.set()
            assert not await history.submit(message.task_id, None, first)
            assert await history.stream.position() == 2

    async def test_lost_ack_still_wins_after_a_successor(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        key = message.task_id
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as left,
            connect(f"nats://{HOST}:{jetstream_server.port}") as right,
        ):
            winner = History(TaskStream(left, subjects, ACK_TIMEOUT))
            successor = History(TaskStream(right, subjects, HUNG_TEST_GUARD))
            await provision(winner.stream, HISTORY_BYTES)
            relay.drop_publish = f"HPUB {subjects.task(key)} ".encode()
            claim = asyncio.create_task(winner.submit(key, None, first))
            while await successor.lookup(key) is None:
                await asyncio.sleep(0)
            current = await successor.lookup(key)
            assert current is not None
            assert await successor.submit(key, current, published(message))
            assert await claim
            assert relay.drop_publish is None
            assert await successor.stream.position() == 3

    async def test_lost_ack_retry_after_lookup_keeps_the_pending_win(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
            connect(f"nats://{HOST}:{jetstream_server.port}") as observer,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            observe = TaskStream(observer, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_request = f"HPUB {subjects.task(message.task_id)} ".encode()
            relay.release.clear()
            with pytest.raises(Unavailable, match="unconfirmed"):
                await history.submit(message.task_id, None, first)
            relay.release.set()
            while await observe.position() < 2:
                await asyncio.sleep(0)
            view = await history.lookup(message.task_id)
            assert view is not None
            assert await history.submit(message.task_id, view, first)
            assert await observe.position() == 2

    async def test_unconfirmed_write_loses_when_another_writer_occupies_the_predecessor(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        other = first.model_copy(update={"created": first.created + 1.0})
        key = message.task_id
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as left,
            connect(f"nats://{HOST}:{jetstream_server.port}") as right,
        ):
            loser = History(TaskStream(left, subjects, ACK_TIMEOUT))
            winner = History(TaskStream(right, subjects, HUNG_TEST_GUARD))
            await provision(loser.stream, HISTORY_BYTES)
            relay.drop_outbound = f"HPUB {subjects.task(key)} ".encode()
            with pytest.raises(Unavailable, match="unconfirmed"):
                await loser.submit(key, None, first)
            assert relay.drop_outbound is None
            assert await winner.submit(key, None, other)
            assert not await loser.submit(key, None, first)
            stored = await winner.lookup(key)
            assert stored is not None
            assert stored.task == other.create(key)
            assert await winner.stream.position() == 2

    async def test_submit_does_not_win_across_an_invalid_suffix(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as left,
            connect(f"nats://{HOST}:{jetstream_server.port}") as right,
        ):
            history = History(TaskStream(left, subjects, HUNG_TEST_GUARD))
            other = TaskStream(right, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_publish_ack = True
            relay.release.clear()
            submit = asyncio.create_task(history.submit(message.task_id, None, first))
            await relay.held.wait()
            await append_broken_opening(other)
            relay.release.set()
            with pytest.raises(Unavailable):
                await submit
            with pytest.raises(Unavailable):
                await history.lookup(message.task_id)

    async def test_submit_does_not_win_across_replaced_history(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as left,
            connect(f"nats://{HOST}:{jetstream_server.port}") as right,
        ):
            history = History(TaskStream(left, subjects, HUNG_TEST_GUARD))
            observer = TaskStream(right, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_publish_ack = True
            relay.release.clear()
            submit = asyncio.create_task(history.submit(message.task_id, None, first))
            await relay.held.wait()
            await _jetstream(right, HUNG_TEST_GUARD).delete_stream(subjects.stream)
            await provision(observer, HISTORY_BYTES)
            relay.release.set()
            with pytest.raises(Unavailable):
                await submit
            with pytest.raises(Unavailable):
                await history.lookup(message.task_id)
            assert await History(observer).lookup(message.task_id) is None

    async def test_missing_history_fails_closed_on_lookup(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            history = History(stream)
            _, message = first_claim(opening())
            with pytest.raises(Unavailable):
                await history.lookup(message.task_id)
            await provision(stream, HISTORY_BYTES)
            with pytest.raises(Unavailable):
                await history.lookup(message.task_id)

    async def test_missing_history_fails_closed_on_submit(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            history = History(stream)
            first, message = first_claim(opening())
            with pytest.raises(Unavailable):
                await history.submit(message.task_id, None, first)
            await provision(stream, HISTORY_BYTES)
            with pytest.raises(Unavailable):
                await history.submit(message.task_id, None, first)

    async def test_lookup_returns_an_isolated_task_copy(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            history = History(stream)
            first, message = first_claim(opening())
            assert await history.submit(message.task_id, None, first)
            view = await history.lookup(message.task_id)
            assert view is not None
            view.task.sealed = True
            again = await history.lookup(message.task_id)
            cold = await History(stream).lookup(message.task_id)
            assert again is not None and cold is not None
            assert again.task.sealed is False
            assert cold.task.sealed is False

    async def test_branch_returns_an_isolated_task_copy(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            history = History(stream)
            first, message = first_claim(opening())
            key = message.task_id
            assert await history.submit(key, None, first)
            current = await history.lookup(key)
            assert current is not None
            fact = published(message)
            assert await history.submit(key, current, fact)
            ready = await history.lookup(key)
            assert ready is not None
            admission = Admit.decide(
                ready.task,
                incoming(message),
                ready.task.sends[fact.key],
                WORKER.name,
                uuid7(),
            )
            assert await history.submit(key, ready, admission)
            branched = await history.branch(admission.delivery.branch)
            branched.task.sealed = True
            again = await history.branch(admission.delivery.branch)
            cold = await History(stream).branch(admission.delivery.branch)
            assert again.task.sealed is False
            assert cold.task.sealed is False

    async def test_warm_lookup_fails_when_history_is_replaced_during_marker_read(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as left,
            connect(f"nats://{HOST}:{jetstream_server.port}") as right,
        ):
            history = History(TaskStream(left, subjects, HUNG_TEST_GUARD))
            observer = TaskStream(right, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            assert await history.submit(message.task_id, None, first)
            relay.hold_request = f"$JS.API.STREAM.MSG.GET.{subjects.stream}".encode()
            relay.release.clear()
            lookup = asyncio.create_task(history.lookup(message.task_id))
            await relay.held.wait()
            await _jetstream(right, HUNG_TEST_GUARD).delete_stream(subjects.stream)
            await provision(observer, HISTORY_BYTES)
            other, replacement = first_claim(opening())
            assert await History(observer).submit(replacement.task_id, None, other)
            relay.release.set()
            with pytest.raises(Unavailable):
                await lookup
            cold = await History(observer).lookup(replacement.task_id)
            assert cold is not None
            assert cold.task == other.create(replacement.task_id)

    async def test_stale_snapshot_does_not_invalidate_a_concurrent_refresh(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as left,
            connect(f"nats://{HOST}:{jetstream_server.port}") as right,
        ):
            history = History(TaskStream(left, subjects, HUNG_TEST_GUARD))
            observer = TaskStream(right, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            assert await history.submit(message.task_id, None, first)
            # Snapshot returns the second STREAM.INFO; hold that stale reply.
            relay.hold_inbound = b"stream_info_response"
            relay.hold_inbound_skip = 1
            stale = asyncio.create_task(history.lookup(message.task_id))
            await relay.held.wait()
            other, claim = first_claim(opening())
            assert await History(observer).submit(claim.task_id, None, other)
            concurrent = await history.lookup(claim.task_id)
            await relay.release_held_inbound()
            delayed = await stale
            later = await history.lookup(claim.task_id)
            assert concurrent is not None
            assert delayed is not None
            assert later is not None
            assert concurrent.task == other.create(claim.task_id)
            assert delayed.task == first.create(message.task_id)
            assert later.task == other.create(claim.task_id)

    async def test_concurrent_submits_on_one_history_award_one_write(
        self, jetstream: OpenJetStream
    ) -> None:
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with jetstream() as conn:
            history = History(TaskStream(conn, subjects, HUNG_TEST_GUARD))
            await provision(history.stream, HISTORY_BYTES)
            winners = await asyncio.gather(
                history.submit(message.task_id, None, first),
                history.submit(message.task_id, None, first),
            )
            assert sorted(winners) == [False, True]
            assert await history.stream.position() == 2

    async def test_retry_returns_true_when_this_history_already_won(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        key = message.task_id
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
            connect(f"nats://{HOST}:{jetstream_server.port}") as observer,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            observe = TaskStream(observer, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_outbound = f"HPUB {subjects.task(key)} ".encode()
            first_submit = asyncio.create_task(history.submit(key, None, first))
            await relay.held.wait()
            second_submit = asyncio.create_task(history.submit(key, None, first))
            while len(relay.held_outbound) < 2:
                await asyncio.sleep(0)
            outcomes = await asyncio.gather(
                first_submit, second_submit, return_exceptions=True
            )
            assert all(isinstance(outcome, Unavailable) for outcome in outcomes)
            await relay.release_held_outbound(drop=frozenset({0}))
            while await observe.position() < 2:
                await asyncio.sleep(0)
            assert await history.submit(key, None, first)
            view = await history.lookup(key)
            assert view is not None
            assert view.task == first.create(key)
            assert await observe.position() == 2

    async def test_concurrent_retries_award_one_recovered_opening(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        key = message.task_id
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
            connect(f"nats://{HOST}:{jetstream_server.port}") as observer,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            observe = TaskStream(observer, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_outbound = f"HPUB {subjects.task(key)} ".encode()
            first_submit = asyncio.create_task(history.submit(key, None, first))
            await relay.held.wait()
            second_submit = asyncio.create_task(history.submit(key, None, first))
            while len(relay.held_outbound) < 2:
                await asyncio.sleep(0)
            outcomes = await asyncio.gather(
                first_submit, second_submit, return_exceptions=True
            )
            assert all(isinstance(outcome, Unavailable) for outcome in outcomes)
            await relay.release_held_outbound(drop=frozenset({0}))
            while await observe.position() < 2:
                await asyncio.sleep(0)
            relay.hold_request = b"next_by_subj"
            relay.release.clear()
            retry_a = asyncio.create_task(history.submit(key, None, first))
            await relay.held.wait()
            retry_b = asyncio.create_task(history.submit(key, None, first))
            relay.release.set()
            recovered = await asyncio.gather(retry_a, retry_b)
            assert sorted(recovered) == [False, True]
            view = await history.lookup(key)
            assert view is not None
            assert view.task == first.create(key)
            assert await observe.position() == 2

    async def test_recovery_keeps_the_pending_win_when_refresh_fails(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        key = message.task_id
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
            connect(f"nats://{HOST}:{jetstream_server.port}") as observer,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            observe = TaskStream(observer, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_request = f"HPUB {subjects.task(key)} ".encode()
            relay.release.clear()
            with pytest.raises(Unavailable, match="unconfirmed"):
                await history.submit(key, None, first)
            relay.release.set()
            while await observe.position() < 2:
                await asyncio.sleep(0)
            relay.lose_info_after = b"next_by_subj"
            with pytest.raises(Timeout):
                await history.submit(key, None, first)
            assert await history.submit(key, None, first)
            view = await history.lookup(key)
            assert view is not None
            assert view.task == first.create(key)
            assert await observe.position() == 2

    async def test_retry_after_an_unconfirmed_write_keeps_the_same_claim(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
            connect(f"nats://{HOST}:{jetstream_server.port}") as observer,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            observe = TaskStream(observer, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_request = f"HPUB {subjects.task(message.task_id)} ".encode()
            relay.release.clear()
            with pytest.raises(Unavailable, match="unconfirmed"):
                await history.submit(message.task_id, None, first)
            relay.release.set()
            while await observe.position() < 2:
                await asyncio.sleep(0)
            assert await history.submit(message.task_id, None, first)
            assert await observe.position() == 2

    async def test_later_submit_with_a_different_event_does_not_take_the_pending_win(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        other = first.model_copy(update={"created": first.created + 1.0})
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
        ):
            history = History(TaskStream(conn, subjects, ACK_TIMEOUT))
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_request = f"HPUB {subjects.task(message.task_id)} ".encode()
            relay.release.clear()
            with pytest.raises(Unavailable, match="unconfirmed"):
                await history.submit(message.task_id, None, first)
            relay.release.set()
            while await history.stream.position() < 2:
                await asyncio.sleep(0)
            assert not await history.submit(message.task_id, None, other)
            assert await history.submit(message.task_id, None, first)
            view = await history.lookup(message.task_id)
            assert view is not None
            assert view.task == first.create(message.task_id)
            assert await history.stream.position() == 2

    async def test_conflict_after_successor_never_transfers_ownership(
        self, jetstream: OpenJetStream
    ) -> None:
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        key = message.task_id
        async with jetstream() as left, jetstream() as right:
            loser = History(TaskStream(left, subjects, HUNG_TEST_GUARD))
            winner = History(TaskStream(right, subjects, HUNG_TEST_GUARD))
            await provision(winner.stream, HISTORY_BYTES)
            assert await loser.lookup(key) is None
            assert await winner.submit(key, None, first)
            assert await winner.submit(
                key, await winner.lookup(key), published(message)
            )
            assert not await loser.submit(key, None, first)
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

    async def test_replaced_history_that_regrows_invalidates_a_warm_guard(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            first, message = first_claim(opening())
            warm = History(stream)
            assert await warm.submit(message.task_id, None, first)
            await _jetstream(conn, HUNG_TEST_GUARD).delete_stream(
                stream.subjects.stream
            )
            await provision(stream, HISTORY_BYTES)
            other, replacement = first_claim(opening())
            assert await History(stream).submit(replacement.task_id, None, other)
            fresh, another = first_claim(opening())
            with pytest.raises(Unavailable):
                await warm.lookup(message.task_id)
            with pytest.raises(Unavailable):
                await warm.submit(another.task_id, None, fresh)
            cold = await History(stream).lookup(replacement.task_id)
            assert cold is not None
            assert cold.task == other.create(replacement.task_id)
            assert await stream.position() == 2

    async def test_delayed_publish_cannot_land_on_a_fresh_generation(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        first_subjects = TaskSubjects(uuid7())
        second_subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as left,
            connect(f"nats://{HOST}:{jetstream_server.port}") as right,
        ):
            history = History(TaskStream(left, first_subjects, HUNG_TEST_GUARD))
            observer = TaskStream(right, first_subjects, HUNG_TEST_GUARD)
            replacement = TaskStream(right, second_subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_request = (
                f"HPUB {first_subjects.task(message.task_id)} ".encode()
            )
            relay.release.clear()
            submit = asyncio.create_task(history.submit(message.task_id, None, first))
            await relay.held.wait()
            await _jetstream(right, HUNG_TEST_GUARD).delete_stream(
                first_subjects.stream
            )
            await provision(replacement, HISTORY_BYTES)
            relay.release.set()
            with pytest.raises(Unavailable):
                await submit
            with pytest.raises(Unavailable):
                await history.lookup(message.task_id)
            assert await History(replacement).lookup(message.task_id) is None
            other, replacement_claim = first_claim(opening())
            assert await History(replacement).submit(
                replacement_claim.task_id, None, other
            )
            cold = await History(replacement).lookup(replacement_claim.task_id)
            assert cold is not None
            assert cold.task == other.create(replacement_claim.task_id)
            assert await replacement.position() == 2
            with pytest.raises(Rejected):
                await observer.position()

    async def test_fresh_generation_cold_reader_ignores_retired_history(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            first_subjects = TaskSubjects(uuid7())
            second_subjects = TaskSubjects(uuid7())
            first_stream = TaskStream(conn, first_subjects, HUNG_TEST_GUARD)
            second_stream = TaskStream(conn, second_subjects, HUNG_TEST_GUARD)
            await provision(first_stream, HISTORY_BYTES)
            first, message = first_claim(opening())
            assert await History(first_stream).submit(message.task_id, None, first)
            await _jetstream(conn, HUNG_TEST_GUARD).delete_stream(first_subjects.stream)
            await provision(second_stream, HISTORY_BYTES)
            cold = History(second_stream)
            assert await cold.lookup(message.task_id) is None
            other, replacement = first_claim(opening())
            assert await cold.submit(replacement.task_id, None, other)
            recovered = await History(second_stream).lookup(replacement.task_id)
            assert recovered is not None
            assert recovered.task == other.create(replacement.task_id)
            with pytest.raises(Unavailable):
                await History(first_stream).lookup(message.task_id)

    async def test_pending_write_does_not_migrate_to_a_fresh_generation(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        first_subjects = TaskSubjects(uuid7())
        second_subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as left,
            connect(f"nats://{HOST}:{jetstream_server.port}") as right,
        ):
            history = History(TaskStream(left, first_subjects, ACK_TIMEOUT))
            replacement = TaskStream(right, second_subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_request = (
                f"HPUB {first_subjects.task(message.task_id)} ".encode()
            )
            relay.release.clear()
            with pytest.raises(Unavailable, match="unconfirmed"):
                await history.submit(message.task_id, None, first)
            await _jetstream(right, HUNG_TEST_GUARD).delete_stream(
                first_subjects.stream
            )
            await provision(replacement, HISTORY_BYTES)
            relay.release.set()
            with pytest.raises(Unavailable):
                await history.submit(message.task_id, None, first)
            assert await History(replacement).lookup(message.task_id) is None
            assert await replacement.position() == 1

    async def test_boolean_predecessor_invalidates_history(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            first, message = first_claim(opening())
            raw = (
                Write(
                    task_id=message.task_id,
                    previous=0,
                    write_id=uuid7(),
                    event=first,
                )
                .model_dump_json()
                .replace('"previous":0', '"previous":false')
            )
            await stream.append(message.task_id, 0, raw.encode())
            with pytest.raises(Unavailable):
                await History(stream).lookup(message.task_id)
            fresh, another = first_claim(opening())
            with pytest.raises(Unavailable):
                await History(stream).submit(another.task_id, None, fresh)

    async def test_boolean_hop_count_invalidates_history(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            first, message = first_claim(opening())
            raw = (
                Write(
                    task_id=message.task_id,
                    previous=0,
                    write_id=uuid7(),
                    event=first,
                )
                .model_dump_json()
                .replace('"hops":0', '"hops":false')
            )
            await stream.append(message.task_id, 0, raw.encode())
            with pytest.raises(Unavailable):
                await History(stream).lookup(message.task_id)

    async def test_reconcile_does_not_win_across_an_invalid_suffix(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        first, message = first_claim(opening())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as left,
            connect(f"nats://{HOST}:{jetstream_server.port}") as right,
        ):
            history = History(TaskStream(left, subjects, ACK_TIMEOUT))
            other = TaskStream(right, subjects, HUNG_TEST_GUARD)
            await provision(history.stream, HISTORY_BYTES)
            relay.hold_request = f"HPUB {subjects.task(message.task_id)} ".encode()
            relay.release.clear()
            with pytest.raises(Unavailable, match="unconfirmed"):
                await history.submit(message.task_id, None, first)
            relay.release.set()
            while await other.position() < 2:
                await asyncio.sleep(0)
            relay.held.clear()
            relay.hold_request = b"next_by_subj"
            relay.release.clear()
            retry = asyncio.create_task(history.submit(message.task_id, None, first))
            await relay.held.wait()
            await append_broken_opening(other)
            relay.release.set()
            with pytest.raises(Unavailable):
                await retry
            with pytest.raises(Unavailable):
                await history.lookup(message.task_id)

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

    async def test_full_stream_refuses_history_submit(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, 512)
            first, message = first_claim(opening())
            with pytest.raises(StreamFull):
                await History(stream).submit(message.task_id, None, first)
            assert await stream.position() == 1

    async def test_warm_cached_task_fails_after_a_later_invalid_record(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            valid, original = first_claim(opening())
            warm = History(stream)
            assert await warm.submit(original.task_id, None, valid)
            current = await warm.lookup(original.task_id)
            assert current is not None
            fact = published(original)
            assert await warm.submit(original.task_id, current, fact)
            ready = await warm.lookup(original.task_id)
            assert ready is not None
            admission = Admit.decide(
                ready.task,
                incoming(original),
                ready.task.sends[fact.key],
                WORKER.name,
                uuid7(),
            )
            assert await warm.submit(original.task_id, ready, admission)
            await append_broken_opening(stream)
            fresh, another = first_claim(opening())
            with pytest.raises(Unavailable):
                await warm.lookup(original.task_id)
            with pytest.raises(Unavailable):
                await warm.branch(admission.delivery.branch)
            with pytest.raises(Unavailable):
                await warm.submit(another.task_id, None, fresh)
            assert await stream.position() == 5

    async def test_fresh_reader_fails_after_a_broken_opening(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            valid, original = first_claim(opening())
            assert await History(stream).submit(original.task_id, None, valid)
            broken = await append_broken_opening(stream)
            fresh, another = first_claim(opening())
            reader = History(stream)
            with pytest.raises(Unavailable):
                await reader.lookup(broken)
            with pytest.raises(Unavailable):
                await reader.lookup(original.task_id)
            with pytest.raises(Unavailable):
                await reader.submit(another.task_id, None, fresh)
            assert await stream.position() == 3

    async def test_empty_payload_invalidates_the_guard(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            warm = History(stream)
            assert await warm.lookup(uuid7()) is None
            empty = uuid7()
            assert await stream.append(empty, 0, b"") == 2
            with pytest.raises(Unavailable):
                await warm.lookup(empty)
            fresh, another = first_claim(opening())
            with pytest.raises(Unavailable):
                await warm.submit(another.task_id, None, fresh)
            with pytest.raises(Unavailable):
                await History(stream).lookup(another.task_id)
            assert await stream.position() == 2

    async def test_claim_started_after_invalid_replay_cannot_win(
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
            with pytest.raises(Unavailable):
                await lookup
            with pytest.raises(Unavailable):
                await claim
            assert await stream.position() == 2

    async def test_interrupted_provision_finishes_on_retry(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
        ):
            stream = TaskStream(conn, subjects, ACK_TIMEOUT)
            relay.drop_outbound = f"HPUB {subjects.marker} ".encode()
            with pytest.raises(Timeout):
                await provision(stream, HISTORY_BYTES)
            assert relay.drop_outbound is None
            with pytest.raises(Rejected, match="incomplete"):
                await stream.position()
            await provision(stream, HISTORY_BYTES)
            assert await stream.position() == 1
            first, message = first_claim(opening())
            assert await History(stream).submit(message.task_id, None, first)

    async def test_lost_marker_ack_leaves_reopenable_history(
        self, jetstream_server: RunningServer
    ) -> None:
        relay = BrokerRelay()
        subjects = TaskSubjects(uuid7())
        async with (
            relay.forward(jetstream_server.port) as port,
            connect(f"nats://{HOST}:{port}") as conn,
            connect(f"nats://{HOST}:{jetstream_server.port}") as observer,
        ):
            stream = TaskStream(conn, subjects, ACK_TIMEOUT)
            observe = TaskStream(observer, subjects, HUNG_TEST_GUARD)
            relay.drop_publish = f"HPUB {subjects.marker} ".encode()
            with pytest.raises(Timeout):
                await provision(stream, HISTORY_BYTES)
            assert relay.drop_publish is None
            await reopen(observe)
            assert await observe.position() == 1
            with pytest.raises(Rejected, match="already exists"):
                await provision(stream, HISTORY_BYTES)
            first, message = first_claim(opening())
            assert await History(observe).submit(message.task_id, None, first)

    async def test_write_on_the_wrong_task_subject_invalidates_history(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            first, message = first_claim(opening())
            other = uuid7()
            raw = Write(
                task_id=message.task_id,
                previous=0,
                write_id=uuid7(),
                event=first,
            )
            await _jetstream(conn, HUNG_TEST_GUARD).publish(
                stream.subjects.task(other), raw.model_dump_json().encode()
            )
            with pytest.raises(Unavailable):
                await History(stream).lookup(message.task_id)

    async def test_two_tasks_claiming_one_branch_invalidate_history(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            history = History(stream)
            branch = uuid7()
            first, message = first_claim(opening())
            assert await history.submit(message.task_id, None, first)
            current = await history.lookup(message.task_id)
            assert current is not None
            fact = published(message)
            assert await history.submit(message.task_id, current, fact)
            ready = await history.lookup(message.task_id)
            assert ready is not None
            admission = Admit.decide(
                ready.task,
                incoming(message),
                ready.task.sends[fact.key],
                WORKER.name,
                branch,
            )
            assert await history.submit(message.task_id, ready, admission)
            other, rival = first_claim(opening())
            assert await history.submit(rival.task_id, None, other)
            current = await history.lookup(rival.task_id)
            assert current is not None
            fact = published(rival)
            assert await history.submit(rival.task_id, current, fact)
            ready = await history.lookup(rival.task_id)
            assert ready is not None
            stolen = Admit.decide(
                ready.task,
                incoming(rival),
                ready.task.sends[fact.key],
                WORKER.name,
                branch,
            )
            raw = Write(
                task_id=rival.task_id,
                previous=ready.sequence,
                write_id=uuid7(),
                event=stolen,
            )
            await stream.append(
                rival.task_id, ready.sequence, raw.model_dump_json().encode()
            )
            with pytest.raises(Unavailable):
                await History(stream).branch(branch)

    async def test_unobserved_branch_is_unavailable(
        self, jetstream: OpenJetStream
    ) -> None:
        async with jetstream() as conn:
            stream = TaskStream(conn, TaskSubjects(uuid7()), HUNG_TEST_GUARD)
            await provision(stream, HISTORY_BYTES)
            history = History(stream)
            first, message = first_claim(opening())
            assert await history.submit(message.task_id, None, first)
            with pytest.raises(Unavailable, match="branch not yet observed"):
                await history.branch(uuid7())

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
                stream = TaskStream(conn, subjects, HUNG_TEST_GUARD)
                await provision(stream, HISTORY_BYTES)
                activate_generation(store)
                await reopen(stream)
            async with signed_in(server, guard) as conn:
                history = History(TaskStream(conn, subjects, HUNG_TEST_GUARD))
                assert await history.submit(message.task_id, None, first)
        restored = TaskSubjects(active_identity(store))
        async with (
            mesh_server(config, users, managed=True) as server,
            signed_in(server, guard) as conn,
        ):
            stream = TaskStream(conn, restored, HUNG_TEST_GUARD)
            await reopen(stream)
            fresh = History(stream)
            result = await fresh.lookup(message.task_id)
            assert result and result.task == first.create(message.task_id)

    async def test_retired_generation_credentials_cannot_open_the_replacement(
        self, tmp_path: Path
    ) -> None:
        store = tmp_path / "broker"
        first = initialize_identity(store)
        subjects = TaskSubjects(first)
        config = pinned(jetstream=True, store_dir=store)
        operator, guard = credential("operator"), credential("guard")
        users = task_authorization(subjects, operator, (guard,))
        first_event, message = first_claim(opening())
        async with mesh_server(config, users, managed=True) as server:
            async with signed_in(server, operator) as conn:
                stream = TaskStream(conn, subjects, HUNG_TEST_GUARD)
                await provision(stream, HISTORY_BYTES)
                activate_generation(store)
            async with signed_in(server, guard) as conn:
                history = History(TaskStream(conn, subjects, HUNG_TEST_GUARD))
                assert await history.submit(message.task_id, None, first_event)
        retire_identity(store)
        replacement = TaskSubjects(issue_identity(store))
        next_operator, next_guard = credential("operator"), credential("guard")
        users = task_authorization(replacement, next_operator, (next_guard,))
        async with mesh_server(config, users, managed=True) as server:
            with pytest.raises(ConnectionFailed):
                async with signed_in(server, guard):
                    pytest.fail("retired credential accepted")
            async with signed_in(server, next_operator) as conn:
                stream = TaskStream(conn, replacement, HUNG_TEST_GUARD)
                await provision(stream, HISTORY_BYTES)
                activate_generation(store)
                await reopen(stream)
            async with signed_in(server, next_guard) as conn:
                history = History(TaskStream(conn, replacement, HUNG_TEST_GUARD))
                assert await history.lookup(message.task_id) is None
                other, replacement_claim = first_claim(opening())
                assert await history.submit(replacement_claim.task_id, None, other)
        assert active_identity(store) == replacement.mesh

    @pytest.mark.parametrize(
        "subject",
        [
            "delete",
            "update",
            "marker",
            "create",
            "agent",
        ],
    )
    async def test_guard_cannot_administer_task_history(
        self, tmp_path: Path, subject: str
    ) -> None:
        store = tmp_path / "broker"
        subjects = TaskSubjects(initialize_identity(store))
        config = pinned(jetstream=True, store_dir=store)
        operator, guard = credential("operator"), credential("guard")
        users = task_authorization(subjects, operator, (guard,))
        forbidden = {
            "delete": f"$JS.API.STREAM.DELETE.{subjects.stream}",
            "update": f"$JS.API.STREAM.UPDATE.{subjects.stream}",
            "marker": subjects.marker,
            "create": f"$JS.API.STREAM.CREATE.{subjects.stream}",
            "agent": agent_subject("worker"),
        }[subject]
        async with mesh_server(config, users, managed=True) as server:
            async with signed_in(server, operator) as conn:
                await provision(
                    TaskStream(conn, subjects, HUNG_TEST_GUARD), HISTORY_BYTES
                )
            async with signed_in(server, guard) as conn:
                mark = server.log.mark()
                await conn.publish(forbidden)
                await conn.flush()
                assert await server.log.until(
                    mark, ("Publish Violation",), timeout=HUNG_TEST_GUARD
                )

    async def test_wrong_guard_credential_is_rejected(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        subjects = TaskSubjects(initialize_identity(store))
        config = pinned(jetstream=True, store_dir=store)
        operator, guard = credential("operator"), credential("guard")
        users = task_authorization(subjects, operator, (guard,))
        async with mesh_server(config, users, managed=True) as server:
            with pytest.raises(ConnectionFailed):
                async with signed_in(server, credential("guard")):
                    pytest.fail("wrong credential accepted")
