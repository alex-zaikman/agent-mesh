"""Route messages between the broker and one agent's shared inbox."""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from enum import Enum, auto
from uuid import UUID

from tachles.bridge.errors import BridgeClosed, SendUnconfirmed
from tachles.bus.client import Connection, Message, Subscription
from tachles.bus.errors import (
    BusError,
    Rejected,
    StreamFull,
)
from tachles.bus.streams import publish
from tachles.contract.envelope import Envelope, decode_envelope
from tachles.contract.errors import ContractError, ProtocolError
from tachles.contract.protocol import (
    Failure,
    FailureCode,
    Reason,
    Received,
    Refused,
    Send,
    Sent,
)
from tachles.contract.spawn import SpawnContract
from tachles.contract.subjects import MESH_STREAM, covered
from tachles.contract.wire import UnknownFields
from tachles.credentials.grants import GrantDenied
from tachles.database.tasks import JournalUnavailable
from tachles.logs.events import ExportField
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.guard import Guard
from tachles.sidecar.ledger import drain
from tachles.sidecar.notices import Notice, NoticeKind
from tachles.sidecar.publication import PublicationScope, sent
from tachles.sidecar.retained import Unavailable
from tachles.sidecar.state import (
    Duplicate,
    Incoming,
    LinkGeneration,
    Opening,
    Reserved,
    envelope_digest,
)
from tachles.sidecar.tasks import Handoff, Outcome, Preparation, Tasks, request_id
from tachles.telemetry import context as ot

logger = logging.getLogger(__name__)
_SETTLEMENT_RETRY = 0.05


class Settlement(Enum):
    ACK = auto()
    TERM = auto()
    RETRY = auto()
    LEAVE_PENDING = auto()
    UNAVAILABLE = auto()


class AgentLink:
    """Validate ingress and keep the shared inbox and authorize every handoff."""

    def __init__(
        self,
        contract: SpawnContract,
        bus: Connection,
        unknown_fields: UnknownFields,
        *,
        tasks: Tasks | Guard,
        capacity: int,
        can_dispatch: Callable[[], bool],
        io_timeout: float,
        stream: SidecarSettings | None = None,
        report: Callable[[Notice], None] | None = None,
    ) -> None:
        self.generation = LinkGeneration()
        self._contract = contract
        self.group = contract.queue_group
        self.io_timeout = io_timeout
        self._stream = stream
        self._report = report
        self.wake: Received | None = None
        self.authority = tasks.authorities.get(contract.name)
        self.turn_active = False
        self.dedicated = False
        self.delivery_deadline: float | None = None
        self.ready = asyncio.Event()
        self._outcome: asyncio.Future[Settlement] | None = None
        self._bus = bus
        self.unknown_fields = unknown_fields
        self.changed = asyncio.Event()
        self._inbox: deque[Incoming] = deque()
        self._capacity = capacity
        self._can_dispatch = can_dispatch
        self._room = asyncio.Event()
        self._room.set()
        self._listeners: dict[asyncio.Event, Callable[[], bool]] = {}
        self._tasks = tasks
        self._claiming = False
        self.turn_timeout: float | None = None
        self.reply_required = False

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
    def inbox(self) -> Incoming | None:
        """Return the head if the service admits dispatch."""
        return (
            self._inbox[0]
            if self._inbox and not self._claiming and self._can_dispatch()
            else None
        )

    @property
    def name(self) -> str:
        return self._contract.name

    @property
    def durable(self) -> bool:
        return self._contract.durable

    @property
    def wait_allowed(self) -> bool:
        return not self._contract.durable or (
            self._can_dispatch() and not self.turn_active
        )

    def matching(self, in_reply_to: UUID) -> Incoming | None:
        """Return the queued delivery that replies to `in_reply_to`."""
        if self._claiming or not self._can_dispatch():
            return None
        for item in self._inbox:
            if item.envelope.in_reply_to == in_reply_to:
                return item
        return None

    def clamped_wait(self, timeout: float) -> float:
        """Bound a wait by remaining task budget and the harness turn timeout."""
        limits = [timeout]
        if self.wake is not None:
            limits.append(self._tasks.remaining(self.wake.task_id))
        if self.authority is not None and self.authority.deadline is not None:
            limits.append(
                max(0.0, self.authority.deadline - asyncio.get_running_loop().time())
            )
        elif self.turn_timeout is not None and self.turn_active:
            limits.append(self.turn_timeout)
        return max(0.0, min(limits))

    @contextmanager
    def track(self, message: Incoming) -> Generator[asyncio.Future[Settlement]]:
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
        self.generation = LinkGeneration()
        self.ready.clear()
        if self._contract.durable:
            self.discard()

    def has_waiter(self) -> bool:
        """Return whether a bridge can submit the head."""
        return any(eligible() for eligible in self._listeners.values())

    def notify(self) -> None:
        """Reconsider dispatch in the supervisor and socket writers."""
        self.changed.set()
        if self._can_dispatch() and not (self.dedicated and self.turn_active):
            self.ready.set()
        for listener in self._listeners:
            listener.set()

    def decode(self, message: Message) -> Incoming | None:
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
        return Incoming(
            envelope=envelope,
            group=message.group,
            headers=dict(message.headers),
            digest=envelope_digest(message.payload),
        )

    async def receive(self, subscription: Subscription) -> None:
        """Stage valid messages in subscription order until the bus closes."""
        while True:
            envelope = self.decode(await subscription.next(None))
            if envelope is not None:
                while not self.offer(envelope):
                    await self._room.wait()

    def offer(self, envelope: Incoming) -> bool:
        """Append one validated delivery if the inbox has room."""
        if len(self._inbox) == self._capacity:
            return False
        self._inbox.append(envelope)
        if len(self._inbox) == self._capacity:
            self._room.clear()
        self.notify()
        return True

    @asynccontextmanager
    async def awaiting_reply(self, parent: UUID) -> AsyncGenerator[None]:
        """Hold the matching waiter while a live reply claim runs."""
        if isinstance(self._tasks, Guard):
            found = await self._tasks.reply_waiter(self._contract.name, parent)
            if found is not None:
                with self._tasks.waiting(self._contract.name, found[1], found[0]):
                    yield
                return
        yield

    async def claim(
        self,
        eligible: Callable[[], bool],
        *,
        wake: bool,
        handoff: Handoff | None = None,
        item: Incoming | None = None,
    ) -> Received | None:
        result = await self._claim(
            eligible, wake=wake, prepare=False, handoff=handoff, item=item
        )
        return result if isinstance(result, Received) else None

    async def prepare(self) -> Preparation | None:
        result = await self._claim(self._can_dispatch, wake=True, prepare=True)
        return result if isinstance(result, Preparation) else None

    def withdraw(self, item: Incoming) -> None:
        for index, queued in enumerate(self._inbox):
            if queued is item:
                del self._inbox[index]
                self._room.set()
                return

    def _holds(self, item: Incoming) -> bool:
        return any(queued is item for queued in self._inbox)

    async def _claim(
        self,
        eligible: Callable[[], bool],
        *,
        wake: bool,
        prepare: bool,
        handoff: Handoff | None = None,
        item: Incoming | None = None,
    ) -> Received | Preparation | None:
        item = self.inbox if item is None else item
        if item is None or not self._holds(item):
            return None
        self._claiming = True

        def available() -> bool:
            return self._holds(item) and self._can_dispatch() and eligible()

        try:
            item._reply_required = self.reply_required
            decision = await self._tasks.admit(
                item,
                self._contract,
                available,
                wake=wake,
                prepare=prepare,
                handoff=handoff,
                report=self._report,
            )
            if not self._holds(item):
                return None
            if isinstance(decision, Preparation):
                return decision
            self.withdraw(item)
            if isinstance(decision, Received):
                return decision
            self._settle_rejection(item, decision, handoff)
            return None
        except (JournalUnavailable, Unavailable, BusError) as error:
            keep_core = not item.consumer and isinstance(error, Unavailable)
            logger.warning(
                "Delivery %s while task authority is unavailable",
                "deferred" if item.consumer or keep_core else "dropped",
                extra={
                    ExportField.TASK_ID.value: str(item.envelope.task_id),
                    "envelope_id": str(item.envelope.id),
                },
            )
            if self._holds(item) and not keep_core:
                self.withdraw(item)
                self.settle(
                    Settlement.LEAVE_PENDING
                    if isinstance(error, JournalUnavailable)
                    else Settlement.UNAVAILABLE
                )
            return None
        except InterruptedError:
            return None
        finally:
            self._claiming = False
            self.notify()

    def _settle_rejection(
        self, item: Incoming, decision: Reason | Duplicate, handoff: Handoff | None
    ) -> None:
        if handoff and handoff.grant and isinstance(decision, Reason):
            # The dedicated owner settles only once revocation has finished.
            raise GrantDenied("profiled delivery refused")
        if decision == Reason.PERMISSION:
            self._notice(NoticeKind.TURN_FAILED, item.envelope, decision)
        match decision:
            case Duplicate.COPY:
                self.settle(Settlement.ACK)
            case Duplicate.STALE:
                # A late ACK would settle the newer worker's attempt too.
                self.settle(Settlement.LEAVE_PENDING)
            case Reason.SELF if item.group:
                self.settle(Settlement.RETRY)
            case _:
                self.settle(Settlement.TERM)

    def owes_reply(self, wake: Received) -> bool:
        """Tell whether a finished turn left its offered reply actions unused."""
        return (
            self.reply_required
            and bool(wake.actions)
            and not self._tasks.answered(self._contract.name, wake)
        )

    async def interrupted(self, wake: Received) -> None:
        if self.reply_required and isinstance(self._tasks, Guard):
            try:
                await self._tasks.interrupt(self.name, wake)
            except BusError, Unavailable:
                self.settle(Settlement.UNAVAILABLE)

    async def failed(self, wake: Received) -> None:
        if (
            self._can_dispatch()
            and self.owes_reply(wake)
            and isinstance(self._tasks, Guard)
        ):
            try:
                if await self._record_turn(self._tasks, wake, failed=True):
                    self.abandon(wake)
            except BusError, Unavailable, TimeoutError:
                self.settle(Settlement.UNAVAILABLE)

    async def _record_turn(
        self, guard: Guard, wake: Received, *, failed: bool = False
    ) -> bool:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + guard.remaining(wake.task_id)
        if self.delivery_deadline is not None:
            deadline = min(deadline, self.delivery_deadline)
        async with asyncio.timeout_at(deadline):
            while True:
                try:
                    return await guard.unanswered(self.name, wake, failed=failed)
                except BusError, Unavailable:
                    if not self._can_dispatch() or not guard.remaining(wake.task_id):
                        raise
                    await asyncio.sleep(_SETTLEMENT_RETRY)

    async def complete(
        self, wake: Received | None, report: Callable[[Notice], None]
    ) -> Settlement:
        """Settle a successful turn only after its reply or silence is known."""
        silent = False
        if wake and self.reply_required and wake.actions:
            if isinstance(self._tasks, Guard):
                try:
                    silent = await self._record_turn(self._tasks, wake)
                except BusError, Unavailable, TimeoutError:
                    logger.warning("turn completion unconfirmed")
                    self.settle(Settlement.UNAVAILABLE)
                    return Settlement.UNAVAILABLE
            else:
                silent = self.owes_reply(wake)
        self.settle(Settlement.ACK)
        if silent and wake:
            report(Notice.unanswered(wake))
            self.abandon(wake)
        return Settlement.ACK

    def abandon(self, wake: Received) -> None:
        self._tasks.abandon(wake)

    def abandoned(self, message: UUID) -> str | None:
        return self._tasks.abandoned(self.wake.task_id, message) if self.wake else None

    def observe_delivery(self, message: Received) -> None:
        self._tasks.observe_delivery(self._contract.name, message)

    def observe_wake(self, message: Received) -> None:
        self._tasks.observe_wake(self._contract.name, message)

    def discard(self) -> None:
        self.generation = LinkGeneration()
        if self._inbox:
            self.settle(Settlement.LEAVE_PENDING)
        self._inbox.clear()

    def _notice(
        self,
        kind: NoticeKind,
        message: Envelope,
        reason: str,
    ) -> None:
        if self._report:
            self._report(
                Notice(
                    kind,
                    message.id,
                    reason=reason,
                    task_id=message.task_id,
                    operation_id=message.operation_id,
                )
            )

    async def send(
        self, request: Send | Opening, active: Callable[[], bool] | None = None
    ) -> Outcome:
        """Reserve a step before publication. Never repeat an uncertain publish."""
        roots = self._stream.durable_roots if self._stream else ()
        with PublicationScope(
            self.generation, roots, self._bus.max_payload
        ) as publication:
            return await self._send(request, active, publication)

    async def _send(
        self,
        request: Send | Opening,
        active: Callable[[], bool] | None,
        publication: PublicationScope,
    ) -> Outcome:
        index = request_id(request)
        try:
            result = await self._tasks.reserve(
                request,
                self._contract,
                active or self._can_dispatch,
                self._bus.max_payload,
                publication,
                None
                if not isinstance(request, Send)
                else (1 if self.wake is None else self.wake.delivery_attempt),
            )
        except JournalUnavailable, Unavailable, BusError:
            return Failure(
                id=index, code=FailureCode.INTERNAL, detail="task store unavailable"
            )
        except ContractError, ProtocolError:
            return Failure(
                id=index,
                code=FailureCode.INVALID_REQUEST,
                detail="invalid target or payload",
            )
        if not isinstance(result, Reserved):
            if isinstance(result, Sent) and isinstance(result.receipt, Refused):
                self._report_budget(result.receipt)
            return result
        return await self._publish_reserved(request, result, publication.headers)

    def _report_budget(self, receipt: Refused) -> None:
        if not self._report or (self.authority and self.authority.after_wake):
            return
        if receipt.code in (
            Reason.TURNS,
            Reason.HOPS,
            Reason.EXPIRED,
            Reason.EXHAUSTED,
        ):
            self._report(
                Notice(
                    NoticeKind.BUDGET_EXHAUSTED,
                    reason=receipt.code,
                    used=receipt.used,
                    limit=receipt.limit,
                    task_id=receipt.task_id,
                    conversation_id=receipt.conversation_id,
                    operation_id=receipt.operation_id,
                )
            )

    async def _publish_reserved(
        self, request: Send | Opening, result: Reserved, headers: dict[str, str]
    ) -> Outcome:
        try:
            async with asyncio.timeout(self.io_timeout):
                refused = await self._publish(result.envelope, result.payload, headers)
            if not refused:
                sent(result.envelope)
            else:
                ot.error("storage_refused")
            return await drain(
                self._tasks.confirm(result.envelope, request, self._contract, refused)
            )
        except asyncio.CancelledError:
            self._notice(NoticeKind.UNCONFIRMED, result.envelope, "interrupted")
            raise
        except (BusError, TimeoutError, JournalUnavailable, Unavailable) as error:
            self._notice(NoticeKind.UNCONFIRMED, result.envelope, type(error).__name__)
            raise SendUnconfirmed(
                BridgeClosed("broker confirmation lost"),
                result.envelope.trace_id,
                request.operation_id,
            ) from error

    async def _publish(
        self, envelope: Envelope, payload: bytes, headers: dict[str, str]
    ) -> bool:
        stream = self._stream
        if not stream or not covered(envelope.target, stream.durable_roots):
            await self._bus.publish(envelope.target, payload, headers=headers)
            await self._bus.flush()
            return False
        reply_to = str(envelope.in_reply_to) if envelope.in_reply_to else None
        try:
            await publish(
                self._bus,
                envelope.target,
                payload,
                timeout=self.io_timeout,
                message_id=str(envelope.id),
                in_reply_to=reply_to,
                headers=headers,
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
            return True
        return False
