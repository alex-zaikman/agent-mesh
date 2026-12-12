"""Route messages between the broker and one agent's shared inbox."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Generator
from contextlib import contextmanager

from agentmesh.bus.client import Connection, Subscription
from agentmesh.bus.errors import ConnectionClosed, InvalidSubject, PayloadTooLarge
from agentmesh.contract.envelope import Envelope, decode_envelope, encode_envelope
from agentmesh.contract.errors import ContractError, ProtocolError, SendRefused
from agentmesh.contract.protocol import Failure, FailureCode, Send, Sent
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.wire import MAX_COUNT, UnknownFields

logger = logging.getLogger(__name__)


class AgentLink:
    """Own an agent's publish path and its single shared inbox slot."""

    def __init__(
        self, contract: SpawnContract, bus: Connection, unknown_fields: UnknownFields
    ) -> None:
        self._contract = contract
        self._bus = bus
        self.unknown_fields = unknown_fields
        self.inbox: Envelope | None = None
        self._room = asyncio.Event()
        self._room.set()
        self._listeners: set[asyncio.Event] = set()
        self._hops = 0

    @contextmanager
    def listen(self, wake: asyncio.Event) -> Generator[None]:
        """Notify a connected session when the inbox fills."""
        self._listeners.add(wake)
        try:
            yield
        finally:
            self._listeners.remove(wake)

    async def receive(self, subscription: Subscription) -> None:
        """Stage valid messages in subscription order until the bus closes."""
        while True:
            message = await subscription.next(None)
            try:
                envelope = decode_envelope(message.payload, self.unknown_fields)
            except ProtocolError:
                logger.warning("Sidecar discarded an invalid broker envelope")
                continue
            if envelope.target != message.subject:
                logger.warning(
                    "Sidecar discarded a broker envelope with a mismatched target"
                )
                continue
            await self._stage(envelope)

    async def _stage(self, envelope: Envelope) -> None:
        """Keep a delivery until a live session submits it to its socket."""
        while self.inbox is not None:
            await self._room.wait()
        self._room.clear()
        self.inbox = envelope
        for listener in self._listeners:
            listener.set()

    def delivered(self, envelope: Envelope) -> None:
        """Commit the submitted delivery and advance the agent's hop baseline."""
        self._hops = min(envelope.hops + 1, MAX_COUNT)
        self.inbox = None
        self._room.set()

    async def send(self, request: Send) -> Sent | Failure:
        """Publish one authorized envelope and confirm it with a broker round trip."""
        try:
            subject = self._contract.send_subject(request.target)
            envelope = Envelope(
                sender=self._contract.name,
                target=subject,
                payload=request.payload,
                done=request.done,
                hops=self._hops,
            )
            payload = encode_envelope(envelope)
        except SendRefused:
            return Failure(
                id=request.id,
                code=FailureCode.SEND_REFUSED,
                detail="send target refused",
            )
        except ContractError, ProtocolError:
            return Failure(
                id=request.id,
                code=FailureCode.INVALID_REQUEST,
                detail="invalid target or payload",
            )

        try:
            await self._bus.publish(subject, payload)
        except PayloadTooLarge:
            return Failure(
                id=request.id,
                code=FailureCode.INVALID_REQUEST,
                detail="payload exceeds broker limit",
            )
        except InvalidSubject, ConnectionClosed:
            return Failure(
                id=request.id,
                code=FailureCode.INTERNAL,
                detail="broker unavailable for send",
            )

        await self._bus.flush()
        return Sent(id=request.id, message_id=envelope.id)
