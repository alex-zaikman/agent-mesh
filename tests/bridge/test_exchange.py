"""Deliveries, typed payloads, and correlation over a real sidecar socket."""

from __future__ import annotations

import asyncio
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, ValidationError

from agentmesh.bridge import Kind
from agentmesh.bridge.client import BridgeClient, connect, parse_payload
from agentmesh.bridge.errors import (
    BridgeProtocolError,
    RemoteFailure,
    SendUnconfirmed,
    WaitPending,
)
from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.protocol import (
    MAX_FRAME_BYTES,
    Delivery,
    DurableDelivery,
    Failure,
    FailureCode,
    Send,
    SendReceipt,
    Sent,
    Wait,
)
from agentmesh.logs.context import correlation, current_correlation_id, current_delivery
from tests.toolkit.bridgepeer import SidecarPeer
from tests.toolkit.messages import (
    RECEIPT,
    REPLY,
    REPLY_OPTIONS,
    a_delivery,
    received,
    redelivery,
)
from tests.toolkit.processes import guard_process_test


class Memo(BaseModel):
    text: str


class TestExchange:
    @guard_process_test
    async def test_model_payload_round_trips_through_the_real_socket(
        self, peer: SidecarPeer
    ) -> None:
        model = Memo(text="one\n雪")
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            sent = peer.task(bridge.reply(Kind.RESULT, model, **REPLY_OPTIONS))
            request = await link.request()
            assert isinstance(request, Send)
            assert request == Send(
                **REPLY,
                id=request.id,
                correlation_id=request.correlation_id,
                payload=model.model_dump_json(),
            )
            message_id = uuid4()
            await link.reply(
                Sent(
                    id=request.id,
                    receipt=SendReceipt(
                        **RECEIPT,
                        message_id=message_id,
                        correlation_id=request.correlation_id,
                    ),
                )
            )
            assert (await sent).message_id == message_id

            wait = peer.task(bridge.wait())
            request = await link.request()
            assert request == Wait(id=request.id, timeout=30)
            delivered = received(
                correlation_id=uuid4(),
                sender="reviewer",
                target="agent.author",
                payload=model.model_dump_json(),
            )
            await link.reply(Delivery(id=request.id, message=delivered))
            assert await wait == delivered
            assert parse_payload(delivered, Memo) == model

    @guard_process_test
    async def test_sends_can_finish_out_of_order_during_a_wait(
        self, peer: SidecarPeer
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            waiting = peer.task(bridge.wait())
            wait_request = await link.request()
            first = peer.task(bridge.reply(Kind.RESULT, "one", **REPLY_OPTIONS))
            first_request = await link.request()
            second = peer.task(bridge.reply(Kind.RESULT, "two", **REPLY_OPTIONS))
            second_request = await link.request()

            with pytest.raises(WaitPending):
                await bridge.wait()
            await link.reply(
                Failure(
                    id=None, code=FailureCode.INVALID_REQUEST, detail="unattributed"
                )
            )
            second_id, first_id = uuid4(), uuid4()
            await link.reply(
                Sent(
                    id=second_request.id,
                    receipt=SendReceipt(
                        **RECEIPT,
                        message_id=second_id,
                        correlation_id=second_request.correlation_id,
                    ),
                )
            )
            assert (await second).message_id == second_id
            assert not first.done()
            assert not waiting.done()
            await link.reply(
                Sent(
                    id=first_request.id,
                    receipt=SendReceipt(
                        **RECEIPT,
                        message_id=first_id,
                        correlation_id=first_request.correlation_id,
                    ),
                )
            )
            await link.reply(Delivery(id=wait_request.id, message=None))
            assert (await first).message_id == first_id
            assert await waiting is None

    @guard_process_test
    async def test_wrong_operation_invalidates_an_otherwise_matching_receipt(
        self, peer: SidecarPeer
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            sent = peer.task(bridge.reply(Kind.RESULT, "work", **REPLY_OPTIONS))
            request = await link.request()
            await link.reply(
                Sent(
                    id=request.id,
                    receipt=SendReceipt(
                        **{**RECEIPT, "operation_id": uuid4()},
                        message_id=uuid4(),
                        correlation_id=request.correlation_id,
                    ),
                )
            )
            with pytest.raises(SendUnconfirmed) as error:
                await sent
            assert error.value.operation_id == request.operation_id
            assert isinstance(error.value.reason, BridgeProtocolError)

    @guard_process_test
    async def test_refusal_leaves_the_connection_usable(
        self, peer: SidecarPeer
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            sent = peer.task(bridge.reply(Kind.RESULT, "hello", **REPLY_OPTIONS))
            request = await link.request()
            await link.reply(
                Failure(
                    id=request.id, code=FailureCode.SEND_REFUSED, detail="target denied"
                )
            )
            with pytest.raises(RemoteFailure) as error:
                await sent
            assert (error.value.code, error.value.detail) == (
                FailureCode.SEND_REFUSED,
                "target denied",
            )

            wait = peer.task(bridge.wait(0))
            request = await link.request()
            assert request == Wait(id=request.id, timeout=0)
            await link.reply(Delivery(id=request.id, message=None))
            assert await wait is None

    @guard_process_test
    async def test_local_validation_does_not_write_a_frame(
        self, peer: SidecarPeer
    ) -> None:
        async with connect(peer.path) as bridge:
            link = await peer.connection()
            with pytest.raises(TypeError, match="kind"):
                await bridge.reply(
                    {"delegate_to": "worker"}, "invalid", **REPLY_OPTIONS
                )
            with pytest.raises(ValueError, match="parent"):
                await bridge.reply(Kind.RESULT, "without a delivery")
            with pytest.raises(ValueError, match="parent"):
                await bridge.delegate("worker", "without a delivery")
            with pytest.raises(ValidationError):
                await bridge.wait(float("inf"))
            with pytest.raises(ProtocolError):
                await bridge.reply(Kind.RESULT, "x" * MAX_FRAME_BYTES, **REPLY_OPTIONS)
            with pytest.raises(ValidationError):
                parse_payload(
                    received(
                        correlation_id=uuid4(),
                        sender="author",
                        target="agent.reviewer",
                        payload='{"text": 1}',
                    ),
                    Memo,
                )

            wait = peer.task(bridge.wait(0))
            request = await link.request()
            assert request == Wait(id=request.id, timeout=0)
            await link.reply(Delivery(id=request.id, message=None))
            assert await wait is None

    @guard_process_test
    async def test_receive_scopes_retry_and_reply_metadata_to_the_turn(
        self, peer: SidecarPeer
    ) -> None:
        message = redelivery()
        async with connect(peer.path) as bridge:
            link = await peer.connection()

            async def deliver() -> None:
                request = await link.request()
                await link.reply(DurableDelivery(id=request.id, message=message))

            sent = peer.task(deliver())
            async with bridge.receive() as received:
                assert received == message
                delivery = current_delivery()
                assert delivery.message_id == message.id
                assert delivery.delivery_attempt == message.delivery_attempt
                assert delivery.in_reply_to == message.in_reply_to
                assert current_correlation_id() == message.correlation_id
            await sent
            assert current_delivery() is None


@guard_process_test
async def test_receive_restores_the_outer_scope_after_cancellation(
    peer: SidecarPeer,
) -> None:
    outer = uuid4()
    message = received(correlation_id=uuid4())
    entered = asyncio.Event()

    async def receive(bridge: BridgeClient) -> UUID | None:
        with correlation(outer):
            try:
                async with bridge.receive() as envelope:
                    assert envelope == message
                    assert current_correlation_id() == message.correlation_id
                    entered.set()
                    await asyncio.Event().wait()
            except asyncio.CancelledError:
                return current_correlation_id()
        raise AssertionError("scoped receive was not cancelled")

    async with connect(peer.path) as bridge:
        link = await peer.connection()
        delivering = peer.task(receive(bridge))
        request = await link.request()
        await link.reply(a_delivery(id=request.id, message=message))
        await entered.wait()
        delivering.cancel()
        assert await delivering == outer
        assert current_correlation_id() is None
