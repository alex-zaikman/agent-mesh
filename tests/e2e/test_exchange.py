"""The Unix bridge exchanges authorized messages through real Core NATS."""

from __future__ import annotations

import asyncio
from unittest.mock import ANY

import pytest

from agentmesh.bridge.client import connect
from agentmesh.bridge.errors import RemoteFailure
from agentmesh.bus.errors import Timeout
from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES, encode_envelope
from agentmesh.contract.protocol import FailureCode
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import agent_subject
from tests.toolkit.messages import an_envelope
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.sidecars import Sidecars

ALICE = SpawnContract("alice", can_talk_to=("bob",))
BOB = SpawnContract("bob", can_talk_to=("alice",))


class TestExchange:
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
            awaiting_reply = tasks.create_task(alice.wait())
            first, second = await asyncio.gather(
                alice.send("bob", "first"), alice.send("bob", "second")
            )

            assert await bob.wait() == an_envelope(
                id=first.message_id,
                correlation_id=first.correlation_id,
                sender="alice",
                target=BOB.subject,
                payload="first",
            )
            assert await bob.wait() == an_envelope(
                id=second.message_id,
                correlation_id=second.correlation_id,
                sender="alice",
                target=BOB.subject,
                payload="second",
            )
            reply_id = await bob.send(ALICE.subject, "reply", done=True)

            assert await awaiting_reply == an_envelope(
                id=reply_id.message_id,
                correlation_id=reply_id.correlation_id,
                sender="bob",
                target=ALICE.subject,
                payload="reply",
                hops=1,
                done=True,
            )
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
            async with sidecars.serve(ALICE) as path, connect(path) as alice:
                with pytest.raises(RemoteFailure) as failure:
                    await alice.send(target, "forbidden")
                assert failure.value.code is FailureCode.SEND_REFUSED
                assert await alice.send("bob", "allowed") == ANY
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
        async with sidecars.serve(ALICE) as path, connect(path) as alice:
            with pytest.raises(RemoteFailure) as failure:
                await alice.send(target, payload)
            assert failure.value.code is FailureCode.INVALID_REQUEST
            assert await alice.send("bob", "valid") == ANY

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

            assert await alice.wait() == valid
            assert await alice.wait(0) is None

    async def test_overlapping_subscriptions_deliver_two_copies_without_publishing(
        self, sidecars: Sidecars
    ) -> None:
        contract = SpawnContract("alice", listen_to=("events.*", "events.>"))
        subject = "events.ready"
        outgoing = "events.marker"
        envelope = an_envelope(target=subject)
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
            await broker.publish(subject, encode_envelope(envelope))
            assert await alice.wait() == envelope
            assert await alice.wait() == envelope
            await broker.publish(outgoing, b"marker")

            assert (await events.next(HUNG_TEST_GUARD)).payload == encode_envelope(
                envelope
            )
            assert (await events.next(HUNG_TEST_GUARD)).payload == b"marker"
            with pytest.raises(Timeout):
                await events.next(0)
