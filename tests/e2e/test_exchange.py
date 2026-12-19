"""The Unix bridge exchanges authorized messages through real Core NATS."""

from __future__ import annotations

import asyncio
from uuid import uuid7

import pytest

from agentmesh.bridge import CustomKind, Kind
from agentmesh.bridge.client import connect
from agentmesh.bridge.errors import RemoteFailure
from agentmesh.bus.errors import Timeout
from agentmesh.contract.conversation import Status
from agentmesh.contract.envelope import (
    MAX_ENVELOPE_BYTES,
    decode_envelope,
    encode_envelope,
)
from agentmesh.contract.protocol import Delivery, FailureCode, Reason, SendReceipt
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import agent_subject
from agentmesh.logs.context import bind_trace
from agentmesh.spawner import presets
from tests.toolkit.grants import PROFILE
from tests.toolkit.messages import a_send, an_envelope
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.sidecars import (
    Sidecars,
    opening_delivery,
    unused_publisher,
    wire_peer,
)
from tests.toolkit.supervision import Work

ALICE = SpawnContract("alice", can_talk_to=("bob",))
BOB = SpawnContract("bob", can_talk_to=("alice",))


class TestExchange:
    async def test_pending_wait_skips_profiled_opening_after_policy_removal(
        self, sidecars: Sidecars
    ) -> None:
        with sidecars.tasks.register(BOB.name, unused_publisher, frozenset({PROFILE})):
            approved = await opening_delivery(sidecars.tasks, BOB, PROFILE)
        observer = await sidecars.observer(publish=(BOB.subject,))
        async with (
            sidecars.serve(BOB) as path,
            wire_peer(path) as peer,
            observer as broker,
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            await peer.start_wait()
            await broker.publish(BOB.subject, encode_envelope(approved.envelope))
            ordinary = await opening_delivery(sidecars.tasks, BOB)
            await broker.publish(BOB.subject, encode_envelope(ordinary.envelope))
            response = await peer.reply()
            assert isinstance(response, Delivery) and response.message
            assert response.message.id == ordinary.envelope.id

    async def test_a_wait_and_concurrent_sends_share_one_socket(
        self, sidecars: Sidecars
    ) -> None:
        async with (
            sidecars.serve(ALICE) as alice_path,
            sidecars.serve(BOB) as bob_path,
            connect(alice_path) as alice,
            connect(bob_path) as bob,
            asyncio.TaskGroup() as tasks,
        ):
            first, second = await asyncio.gather(
                sidecars.tasks.start_task("alice", "bob", "first"),
                sidecars.tasks.start_task("alice", "bob", "second"),
            )
            one, two = await bob.wait(), await bob.wait()
            assert [
                (m.id, m.trace_id, m.sender, m.target, m.payload, m.hops)
                for m in (one, two)
            ] == [
                (r.message_id, r.trace_id, "alice", BOB.subject, text, 0)
                for r, text in ((first, "first"), (second, "second"))
            ]
            assert one.conversation_id != two.conversation_id
            waiting = tasks.create_task(bob.wait())
            replies = await asyncio.gather(
                *(bob.reply(Kind.RESULT, "reply", parent=m) for m in (one, two))
            )
            for request, receipt in zip((one, two), replies, strict=True):
                answer = await alice.wait()
                assert (
                    answer.id,
                    answer.in_reply_to,
                    answer.sender,
                    answer.target,
                    answer.hops,
                    answer.done,
                    answer.status,
                    answer.actions,
                ) == (
                    receipt.message_id,
                    request.id,
                    "bob",
                    ALICE.subject,
                    1,
                    True,
                    Status.CLOSED,
                    (),
                )
            await sidecars.tasks.start_task("alice", "bob", "next")
            assert (await waiting).payload == "next"
            assert await alice.wait(0) is None

    @pytest.mark.parametrize("target", ["stranger", agent_subject("stranger")])
    async def test_refused_send_never_reaches_the_broker(
        self, sidecars: Sidecars, target: str
    ) -> None:
        stranger = agent_subject("stranger")
        observer = await sidecars.observer(publish=(stranger,), subscribe=(stranger,))
        async with observer as broker:
            rejected = await broker.subscribe(stranger)
            await broker.flush()
            async with (
                sidecars.serve(ALICE) as path,
                sidecars.serve(BOB),
                connect(path) as alice,
            ):
                await sidecars.tasks.start_task(
                    "bob", "alice", "work", delegates={"alice": presets.notification()}
                )
                parent = await alice.wait()
                failure = await alice.delegate(target, "forbidden", parent=parent)
                assert failure.code == Reason.PERMISSION
                assert isinstance(
                    await sidecars.tasks.start_task("alice", "bob", "allowed"),
                    SendReceipt,
                )
            await broker.publish(stranger, b"marker")
            assert (await rejected.next(HUNG_TEST_GUARD)).payload == b"marker"

    @pytest.mark.parametrize(
        "target, payload",
        [
            ("agent.*", "invalid target"),
            ("bob", "x" * MAX_ENVELOPE_BYTES),
        ],
        ids=["wildcard target", "oversized envelope"],
    )
    async def test_invalid_send_has_a_correlated_recoverable_failure(
        self, sidecars: Sidecars, target: str, payload: str
    ) -> None:
        async with sidecars.serve(ALICE) as path, connect(path):
            with pytest.raises(RemoteFailure) as failure:
                await sidecars.tasks.start_task("alice", target, payload)
            assert failure.value.code is FailureCode.INVALID_REQUEST
            assert isinstance(
                await sidecars.tasks.start_task("alice", "bob", "valid"), SendReceipt
            )

    async def test_invalid_or_unlisted_broker_messages_are_not_delivered(
        self, sidecars: Sidecars
    ) -> None:
        unlisted = "events.unlisted"
        observer = await sidecars.observer(publish=(ALICE.subject, unlisted))
        valid = an_envelope(target=ALICE.subject)
        mismatch = an_envelope(target=BOB.subject)
        hidden = an_envelope(target=unlisted)
        async with (
            sidecars.serve(ALICE) as path,
            connect(path) as alice,
            observer as broker,
        ):
            await broker.publish(unlisted, encode_envelope(hidden))
            await broker.publish(ALICE.subject, b"invalid")
            await broker.publish(ALICE.subject, encode_envelope(mismatch))
            await broker.publish(ALICE.subject, encode_envelope(valid))
            await broker.flush()

            job = Work(ALICE.subject, "registered")
            await sidecars.publish(job)
            assert await alice.wait() == job.expected()
            assert await alice.wait(0) is None

    async def test_overlapping_subscriptions_deliver_one_copy_without_publishing(
        self, sidecars: Sidecars
    ) -> None:
        contract = SpawnContract("alice", listen_to=("events.*", "events.>"))
        subject = "events.ready"
        outgoing = "events.marker"
        job = Work(subject, "one")
        observer = await sidecars.observer(
            publish=(subject, outgoing), subscribe=("events.>",)
        )

        async with (
            sidecars.serve(contract) as path,
            connect(path) as alice,
            observer as broker,
        ):
            events = await broker.subscribe("events.>")
            await broker.flush()
            await sidecars.publish(job)
            assert await alice.wait() == job.expected()
            marker = Work(outgoing, "marker")
            await sidecars.publish(marker)
            assert await alice.wait() == marker.expected()
            assert [
                decode_envelope((await events.next(HUNG_TEST_GUARD)).payload).id
                for _ in range(2)
            ] == [job.id, marker.id]
            with pytest.raises(Timeout):
                await events.next(0)

    async def test_reconnect_after_partial_receipt_does_not_publish_twice(
        self, sidecars: Sidecars
    ) -> None:
        observer = await sidecars.observer(
            publish=(ALICE.subject,), subscribe=(ALICE.subject,)
        )
        async with (
            sidecars.serve(ALICE),
            sidecars.serve(BOB) as worker,
            connect(worker) as bob,
            observer as bus,
        ):
            subscription = await bus.subscribe(ALICE.subject)
            await bus.flush()
            await sidecars.tasks.start_task(
                ALICE.name, BOB.name, "work", conversation=presets.request_reply()
            )
            message = await bob.wait()
            request = a_send(
                in_reply_to=message.id,
                conversation_id=message.conversation_id,
                operation_id=uuid7(),
            )
            async with wire_peer(worker) as interrupted:
                await interrupted.send(request)
                assert await interrupted.reader.readexactly(1) == b"{"
            original = decode_envelope(
                (await subscription.next(HUNG_TEST_GUARD)).payload
            )
            trace = uuid7()
            with bind_trace(trace):
                replay = await bob.reply(
                    Kind.RESULT,
                    request.payload,
                    operation_id=request.operation_id,
                    parent=message,
                )
            assert (replay.message_id, replay.trace_id, replay.status) == (
                original.id,
                original.trace_id,
                Status.CLOSED,
            )
            assert (
                await bob.reply(CustomKind("thanks"), "thanks", parent=message)
            ).code == Reason.CLOSED
            await bus.publish(ALICE.subject, b"marker")
            assert (await subscription.next(HUNG_TEST_GUARD)).payload == b"marker"
