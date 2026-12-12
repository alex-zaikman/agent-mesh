"""Route messages between the broker and one agent's shared inbox."""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import Callable, Generator
from contextlib import contextmanager

from agentmesh.bus.client import Connection, Message, Subscription
from agentmesh.bus.errors import ConnectionClosed, InvalidSubject, PayloadTooLarge
from agentmesh.contract.envelope import Envelope, decode_envelope, encode_envelope
from agentmesh.contract.errors import ContractError, ProtocolError, SendRefused
from agentmesh.contract.protocol import Failure, FailureCode, Send, SendReceipt, Sent
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.wire import MAX_COUNT, UnknownFields

logger = logging.getLogger(__name__)


class AgentLink:
    """Validate ingress and keep the shared inbox and outbound hop baseline."""

    def __init__(
        self,
        contract: SpawnContract,
        bus: Connection,
        unknown_fields: UnknownFields,
        *,
        capacity: int,
        can_dispatch: Callable[[], bool],
    ) -> None:
        self._contract = contract
        self._bus = bus
        self.unknown_fields = unknown_fields
        self.changed = asyncio.Event()
        self._inbox: deque[Envelope] = deque()
        self._capacity = capacity
        self._can_dispatch = can_dispatch
        self._room = asyncio.Event()
        self._room.set()
        self._listeners: dict[asyncio.Event, Callable[[], bool]] = {}
        self._hops = 0

    @contextmanager
    def listen(
        self, wake: asyncio.Event, eligible: Callable[[], bool]
    ) -> Generator[None]:
        """Notify a connected session when the inbox fills."""
        self._listeners[wake] = eligible
        try:
            yield
        finally:
            del self._listeners[wake]
            self.changed.set()

    @property
    def inbox(self) -> Envelope | None:
        """Return the head if the service admits dispatch."""
        return self._inbox[0] if self._inbox and self._can_dispatch() else None

    def has_waiter(self) -> bool:
        """Return whether a bridge can submit the head."""
        return any(eligible() for eligible in self._listeners.values())

    def notify(self) -> None:
        """Reconsider dispatch in the supervisor and socket writers."""
        self.changed.set()
        for listener in self._listeners:
            listener.set()

    def decode(self, message: Message) -> Envelope | None:
        """Accept valid envelopes addressed to the actual broker subject."""
        try:
            envelope = decode_envelope(message.payload, self.unknown_fields)
        except ProtocolError:
            logger.warning("Sidecar discarded an invalid broker envelope")
            return None
        if envelope.target != message.subject:
            logger.warning(
                "Sidecar discarded a broker envelope with a mismatched target"
            )
            return None
        return envelope

    async def receive(self, subscription: Subscription) -> None:
        """Stage valid messages in subscription order until the bus closes."""
        while True:
            envelope = self.decode(await subscription.next(None))
            if envelope is not None:
                while not self.offer(envelope):
                    await self._room.wait()

    def offer(self, envelope: Envelope) -> bool:
        """Append one validated delivery if the inbox has room."""
        if len(self._inbox) == self._capacity:
            return False
        self._inbox.append(envelope)
        if len(self._inbox) == self._capacity:
            self._room.clear()
        if len(self._inbox) == 1:
            self.notify()
        return True

    def claim(self) -> Envelope:
        """Remove the head and advance the agent's hop baseline."""
        envelope = self._inbox.popleft()
        self._hops = min(envelope.hops + 1, MAX_COUNT)
        self._room.set()
        self.notify()
        return envelope

    def discard(self) -> None:
        """Release queued deliveries when the service ends."""
        self._inbox.clear()

    async def send(self, request: Send) -> Sent | Failure:
        """Publish one authorized envelope and confirm it with a broker round trip."""
        try:
            subject = self._contract.send_subject(request.target)
            envelope = Envelope(
                correlation_id=request.correlation_id,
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
        return Sent(
            id=request.id,
            receipt=SendReceipt(
                message_id=envelope.id, correlation_id=envelope.correlation_id
            ),
        )
