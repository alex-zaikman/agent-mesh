"""Route messages between the broker and one agent's shared inbox."""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import Callable, Generator
from contextlib import contextmanager
from enum import Enum, auto

from agentmesh.bus.client import Connection, Message, Subscription
from agentmesh.bus.errors import (
    ConnectionClosed,
    InvalidSubject,
    PayloadTooLarge,
    Rejected,
    StreamFull,
)
from agentmesh.bus.streams import publish
from agentmesh.contract.envelope import Envelope, decode_envelope, encode_envelope
from agentmesh.contract.errors import ContractError, ProtocolError, SendRefused
from agentmesh.contract.protocol import (
    Failure,
    FailureCode,
    Reply,
    Send,
    SendReceipt,
    Sent,
    StorageRefused,
)
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.subjects import MESH_STREAM, covered
from agentmesh.contract.wire import MAX_COUNT, UnknownFields
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.notices import Notice, NoticeKind

logger = logging.getLogger(__name__)


class Settlement(Enum):
    ACK = auto()
    RETRY = auto()
    LEAVE_PENDING = auto()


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
        io_timeout: float,
        stream: SidecarSettings | None = None,
        report: Callable[[Notice], None] | None = None,
    ) -> None:
        self._contract = contract
        self.io_timeout = io_timeout
        self._stream = stream
        self._report = report
        self.turn_active = False
        self.ready = asyncio.Event()
        self._outcome: asyncio.Future[Settlement] | None = None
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

    @property
    def wait_allowed(self) -> bool:
        return not self._contract.durable or (
            self._can_dispatch() and not self.turn_active
        )

    @contextmanager
    def track(self, message: Envelope) -> Generator[asyncio.Future[Settlement]]:
        """One durable pull owns this slot until processed or handed off."""
        outcome: asyncio.Future[Settlement] = asyncio.get_running_loop().create_future()
        self._outcome = outcome
        try:
            if not self.offer(message):
                raise RuntimeError("durable pull exceeded inbox capacity")
            yield outcome
        finally:
            self._outcome = None

    def settle(self, decision: Settlement) -> None:
        if self._outcome is not None and not self._outcome.done():
            self._outcome.set_result(decision)

    def retire(self) -> None:
        self.ready.clear()
        if self._contract.durable:
            self.discard()

    def has_waiter(self) -> bool:
        """Return whether a bridge can submit the head."""
        return any(eligible() for eligible in self._listeners.values())

    def notify(self) -> None:
        """Reconsider dispatch in the supervisor and socket writers."""
        self.changed.set()
        if self._can_dispatch():
            self.ready.set()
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
        if self._inbox:
            self.settle(Settlement.LEAVE_PENDING)
        self._inbox.clear()

    async def send(self, request: Send | Reply) -> Sent | Failure | StorageRefused:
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
            if self._stream and covered(subject, self._stream.durable_roots):
                refusal = await self._store(request, envelope, payload, self._stream)
                if refusal is not None:
                    return refusal
            elif isinstance(request, Reply):
                return Failure(
                    id=request.id,
                    code=FailureCode.INVALID_REQUEST,
                    detail="reply requires a durable route",
                )
            else:
                await self._bus.publish(subject, payload)
                await self._bus.flush()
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

        return Sent(
            id=request.id,
            receipt=SendReceipt(
                message_id=envelope.id, correlation_id=envelope.correlation_id
            ),
        )

    async def _store(
        self,
        request: Send | Reply,
        envelope: Envelope,
        payload: bytes,
        stream: SidecarSettings,
    ) -> StorageRefused | None:
        reply_to = str(request.in_reply_to) if isinstance(request, Reply) else None
        try:
            await publish(
                self._bus,
                envelope.target,
                payload,
                timeout=self.io_timeout,
                message_id=str(envelope.id),
                in_reply_to=reply_to,
            )
        except Rejected as error:
            logger.warning(
                "Storage refused message %s on %s (limit %d): %s",
                envelope.id,
                MESH_STREAM,
                stream.stream_max_bytes,
                type(error).__name__,
            )
            if self._report and isinstance(error, StreamFull):
                self._report(
                    Notice(
                        NoticeKind.STORAGE_FULL,
                        envelope.id,
                        stream=MESH_STREAM,
                        limit=stream.stream_max_bytes,
                    )
                )
            return StorageRefused(id=request.id, message_id=envelope.id)
        return None
