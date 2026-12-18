"""Correlate requests and replies on one Unix connection to a sidecar."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid7

from pydantic import BaseModel

from agentmesh.bridge.errors import (
    BridgeClosed,
    BridgeError,
    BridgeProtocolError,
    RemoteFailure,
    SendUnconfirmed,
    WaitPending,
)
from agentmesh.contract.approval import APPROVAL_TIMEOUT, Consent, Proposal
from agentmesh.contract.conversation import MessageKind
from agentmesh.contract.envelope import Envelope, payload_text
from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.files import Arguments, Handle, Result, StateReply, StateRequest
from agentmesh.contract.protocol import (
    FRAME_END,
    MAX_FRAME_BYTES,
    STORAGE_REFUSED,
    Ask,
    Decided,
    Delegation,
    Delivery,
    DurableDelivery,
    Failure,
    FailureCode,
    Manage,
    Managed,
    Received,
    Refused,
    Request,
    Response,
    Send,
    SendAction,
    SendReceipt,
    Sent,
    StorageRefused,
    Wait,
    decode_response,
    encode_frame,
)
from agentmesh.contract.storage import STATE_TIMEOUT, Op, Status
from agentmesh.contract.team import (
    MANAGEMENT_TIMEOUT,
    Action,
    ListAgents,
    ManagementResult,
    ManagementStatus,
)
from agentmesh.contract.trace import MessageRef
from agentmesh.contract.wire import MAX_COUNT
from agentmesh.logs.context import (
    current_delivery,
    current_trace_id,
    message_context,
    without_request_context,
)
from agentmesh.settings.wire import WireSettings

logger = logging.getLogger(__name__)


_WRONG_FRAME = "sidecar replied with the wrong frame type"

type ReplyType = type[Sent | Delivery | Managed | Decided | StateReply]


@dataclass
class ResponseTrace:
    """Carry a checked receipt through a single tool invocation."""

    trace_id: UUID | None = None


response_trace: ContextVar[ResponseTrace | None] = ContextVar(
    "response_trace", default=None
)


def _record_receipt(reply: StateReply | Decided | Managed) -> None:
    if capture := response_trace.get():
        capture.trace_id = reply.trace_id


@dataclass
class PendingRequest:
    """A dispatched request awaiting a matching reply."""

    reply_type: ReplyType
    outcome: asyncio.Future[Response | BridgeError]
    trace_id: UUID | None
    operation_id: UUID | None

    def validate_reply(self, reply: Response) -> None:
        """Reject a frame that belongs to a different operation or conversation."""
        if isinstance(reply, Failure):
            return
        if isinstance(reply, DurableDelivery) and self.reply_type is Delivery:
            return
        refused_send = isinstance(reply, StorageRefused) and self.reply_type is Sent
        if not refused_send and not isinstance(reply, self.reply_type):
            raise BridgeProtocolError(_WRONG_FRAME)
        if isinstance(reply, (StateReply, Decided, Managed)):
            self._validate_receipt(reply)
        if isinstance(reply, (Sent, StorageRefused)):
            self._validate_send(reply)

    def _validate_receipt(self, reply: StateReply | Decided | Managed) -> None:
        if isinstance(reply, StateReply):
            operation_id = reply.operation_id
            kind = "state"
        else:
            operation_id = reply.receipt.operation_id
            kind = "approval" if isinstance(reply, Decided) else "management"
        if operation_id != self.operation_id:
            raise BridgeProtocolError(f"wrong {kind} receipt")

    def _validate_send(self, reply: Sent | StorageRefused) -> None:
        if (
            isinstance(reply, Sent)
            and isinstance(reply.receipt, SendReceipt)
            and self.trace_id is not None
            and reply.receipt.trace_id != self.trace_id
        ):
            raise BridgeProtocolError("sidecar returned a different trace ID")
        if (
            isinstance(reply, Sent) and reply.receipt.operation_id != self.operation_id
        ) or (
            isinstance(reply, StorageRefused)
            and reply.operation_id != self.operation_id
        ):
            raise BridgeProtocolError("sidecar returned a different operation ID")


def _delivery_trace(parent: Received | MessageRef | None) -> UUID | None:
    """Only an exact delivery can establish an expected reply trace."""
    if isinstance(parent, Received):
        return parent.trace_id
    if parent is not None and parent == current_delivery():
        return current_trace_id()
    return None


def _reply_delay(request: Request) -> float:
    match request:
        case Wait():
            return request.timeout
        case StateRequest():
            return STATE_TIMEOUT
        case Manage():
            return MANAGEMENT_TIMEOUT
        case Ask():
            return APPROVAL_TIMEOUT
        case Send():
            return 0


class BridgeClient:
    """Receive messages, reply and delegate over one sidecar connection."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        settings: WireSettings,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._settings = settings
        self._writes = asyncio.Lock()
        self._pending: dict[int, PendingRequest] = {}
        self._next_id = 0
        self._waiting = False
        self._terminal: BridgeError | None = None
        self._cleanup: asyncio.Task[None] | None = None
        self._receive = asyncio.create_task(
            self._receive_replies(), context=without_request_context()
        )

    @classmethod
    async def open(cls, path: str | Path, *, settings: WireSettings) -> BridgeClient:
        """Open a Unix socket using a snapshot of the process wire settings."""
        try:
            async with asyncio.timeout(settings.io_timeout):
                reader, writer = await asyncio.open_unix_connection(
                    path, limit=MAX_FRAME_BYTES
                )
        except OSError:
            raise BridgeClosed("could not connect to the sidecar") from None
        return cls(reader, writer, settings)

    @property
    def closed(self) -> bool:
        """Report whether the connection has stopped accepting requests."""
        return self._terminal is not None

    async def reply(
        self,
        kind: MessageKind,
        payload: str | BaseModel,
        *,
        parent: Received | MessageRef | None = None,
        operation_id: UUID | None = None,
    ) -> SendReceipt | Refused:
        """Reply to the active delivery or an explicit parent from wait().

        Use Kind for presets or CustomKind for customer-defined replies.
        The sidecar supplies the destination. Retain operation_id for retries.
        """
        if not isinstance(kind, str):
            raise TypeError("reply kind must be a string")
        return await self._send(kind, payload, parent, operation_id)

    async def delegate(
        self,
        target: str,
        payload: str | BaseModel,
        *,
        parent: Received | MessageRef | None = None,
        operation_id: UUID | None = None,
    ) -> SendReceipt | Refused:
        """Open granted child work under the parent's task budget."""
        return await self._send(
            Delegation(delegate_to=target), payload, parent, operation_id
        )

    async def _send(
        self,
        action: SendAction,
        payload: str | BaseModel,
        parent: Received | MessageRef | None,
        operation_id: UUID | None,
    ) -> SendReceipt | Refused:
        if parent is None:
            parent = current_delivery()
        if parent is None:
            raise ValueError("pass parent outside an active delivery")
        request = Send(
            id=self._allocate_id(),
            action=action,
            payload=payload_text(payload),
            operation_id=operation_id or uuid7(),
            conversation_id=parent.conversation_id,
            in_reply_to=parent.message_id,
        )
        return (await self._exchange(request, Sent, parent=parent)).receipt

    async def state_request(self, op: Op, args: Arguments) -> Result:
        request = StateRequest(
            id=self._allocate_id(),
            operation_id=uuid7(),
            op=op,
            arguments=args,
        )
        reply = await self._exchange(request, StateReply)
        if reply.op != op or (
            isinstance(args, Handle)
            and reply.result.status in (Status.OK, Status.IDLE)
            and reply.result.handle != args.handle
        ):
            raise BridgeProtocolError("wrong state operation")
        _record_receipt(reply)
        return reply.result

    async def request_approval(self, arguments: Proposal) -> Consent:
        request = Ask(
            id=self._allocate_id(),
            arguments=arguments,
        )
        reply = await self._exchange(request, Decided)
        _record_receipt(reply)
        return reply.receipt

    async def manage(self, action: Action, arguments: ListAgents) -> ManagementResult:
        request = Manage(
            id=self._allocate_id(),
            action=action,
            arguments=arguments,
        )
        try:
            reply = await self._exchange(request, Managed)
            _record_receipt(reply)
            return reply.receipt
        except BridgeError:
            if request.operation_id is None:
                raise
            return ManagementResult(
                result=ManagementStatus.UNCONFIRMED, operation_id=request.operation_id
            )

    async def wait(self, timeout: float | None = None) -> Received | None:
        """Receive next while idle. Durable turns must return before receiving again.

        A drained handoff can be acknowledged before the client processes it.
        """
        self._require_open()
        if self._waiting:
            raise WaitPending(
                "Finish or cancel the existing wait before starting another."
            )
        request = Wait(
            id=self._allocate_id(),
            timeout=self._settings.wait_timeout if timeout is None else timeout,
        )
        self._waiting = True
        try:
            return (await self._exchange(request, Delivery)).message
        finally:
            self._waiting = False

    @asynccontextmanager
    async def receive(
        self, timeout: float | None = None
    ) -> AsyncGenerator[Received | None]:
        """Bind a received message for the duration of its processing."""
        message = await self.wait(timeout)
        if message is None:
            yield None
            return
        with message_context(message):
            yield message

    async def close(self) -> None:
        """Close the socket and join its cleanup."""
        await asyncio.shield(self._retire(BridgeClosed("sidecar connection closed")))

    def _require_open(self) -> None:
        if self._terminal is not None:
            raise type(self._terminal)(str(self._terminal))

    def _allocate_id(self) -> int:
        self._require_open()
        if self._next_id > MAX_COUNT:
            failure = BridgeClosed("sidecar request IDs exhausted")
            self._retire(failure)
            raise failure
        request_id = self._next_id
        self._next_id += 1
        return request_id

    async def _exchange[Result: (Sent, Delivery, Managed, Decided, StateReply)](
        self,
        request: Request,
        reply_type: type[Result],
        *,
        parent: Received | MessageRef | None = None,
    ) -> Result:
        frame = encode_frame(request)
        pending = PendingRequest(
            reply_type,
            asyncio.get_running_loop().create_future(),
            _delivery_trace(parent),
            request.operation_id if not isinstance(request, Wait) else None,
        )
        reply = await self._round_trip(request, frame, pending)
        if isinstance(reply, BridgeError) and isinstance(request, Send):
            raise SendUnconfirmed(
                type(reply)(str(reply)), pending.trace_id, request.operation_id
            )
        if isinstance(reply, BridgeError):
            raise type(reply)(str(reply))
        if isinstance(reply, Failure):
            raise RemoteFailure(
                reply.code, reply.detail, reply.trace_id or pending.trace_id
            )
        if isinstance(reply, StorageRefused):
            raise RemoteFailure(
                FailureCode.STORAGE_REFUSED,
                STORAGE_REFUSED,
                reply.trace_id,
                message_id=reply.message_id,
                operation_id=reply.operation_id,
            )
        if isinstance(reply, DurableDelivery):
            reply = Delivery(id=reply.id, message=reply.message)
        if not isinstance(reply, reply_type):
            raise BridgeProtocolError(_WRONG_FRAME)
        return reply

    async def _round_trip(
        self,
        request: Request,
        frame: bytes,
        pending: PendingRequest,
    ) -> Response | BridgeError:
        outcome: asyncio.Future[Response | BridgeError] | None = None
        try:
            deadline = asyncio.get_running_loop().time() + self._settings.io_timeout
            async with asyncio.timeout_at(deadline), self._writes:
                self._require_open()
                outcome = pending.outcome
                self._pending[request.id] = pending
                await self._write_frame(frame)
            async with asyncio.timeout_at(deadline + _reply_delay(request)):
                return await asyncio.shield(outcome)
        except TimeoutError:
            if outcome is None:
                raise BridgeClosed("sidecar write admission timed out") from None
            if not outcome.done():
                self._retire(BridgeClosed("sidecar request timed out after dispatch"))
            return outcome.result()
        except asyncio.CancelledError:
            if outcome is not None and not outcome.done():
                self._retire(BridgeClosed("sidecar request cancelled after dispatch"))
            raise

    async def _write_frame(self, frame: bytes) -> None:
        try:
            self._writer.write(frame)
            await self._writer.drain()
        except OSError:
            self._retire(BridgeClosed("sidecar connection lost while writing"))

    async def _receive_replies(self) -> None:
        try:
            while True:
                line = await self._reader.readuntil(FRAME_END)
                reply = decode_response(line, self._settings.unknown_fields)
                self._deliver(reply)
        except asyncio.IncompleteReadError as error:
            reason = (
                BridgeProtocolError("sidecar closed mid-frame")
                if error.partial
                else BridgeClosed("sidecar closed the connection")
            )
        except asyncio.LimitOverrunError:
            reason = BridgeProtocolError("sidecar frame exceeds the byte limit")
        except ProtocolError:
            reason = BridgeProtocolError("invalid sidecar reply frame")
        except BridgeProtocolError as error:
            reason = error
        except OSError:
            reason = BridgeClosed("sidecar connection lost while reading")
        self._retire(reason)

    def _deliver(self, reply: Response) -> None:
        if reply.id is None:
            return
        pending = self._pending.get(reply.id)
        if pending is None:
            raise BridgeProtocolError("sidecar replied to an unknown request")
        pending.validate_reply(reply)
        del self._pending[reply.id]
        # The waiter resumes in its own task context. The response carries the IDs.
        pending.outcome.set_result(reply)

    def _retire(self, reason: BridgeError) -> asyncio.Task[None]:
        if self._cleanup is None:
            self._terminal = reason
            if isinstance(reason, BridgeProtocolError):
                logger.warning("Sidecar connection retired: %s", reason)
            for pending in self._pending.values():
                pending.outcome.set_result(reason)
            self._pending.clear()
            self._writer.transport.abort()
            self._cleanup = asyncio.create_task(
                self._finish_close(), context=without_request_context()
            )
        return self._cleanup

    async def _finish_close(self) -> None:
        self._receive.cancel()
        with suppress(asyncio.CancelledError):
            await self._receive
        with suppress(OSError, TimeoutError):
            async with asyncio.timeout(self._settings.io_timeout):
                await self._writer.wait_closed()


@asynccontextmanager
async def connect(path: str | Path) -> AsyncGenerator[BridgeClient]:
    """Open an agent's sidecar socket and close it on exit."""
    client = await BridgeClient.open(path, settings=WireSettings())
    try:
        yield client
    finally:
        await client.close()


def parse_payload[Model: BaseModel](
    message: Envelope | Received, model_type: type[Model]
) -> Model:
    """Validate a delivered text payload using the caller's model."""
    return model_type.model_validate_json(message.payload)
