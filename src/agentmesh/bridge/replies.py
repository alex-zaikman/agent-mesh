"""Check reply identity and translate sidecar responses for the waiting caller."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from uuid import UUID

from agentmesh.bridge.errors import (
    BridgeError,
    BridgeProtocolError,
    RemoteFailure,
    SendUnconfirmed,
)
from agentmesh.contract.approval import APPROVAL_TIMEOUT
from agentmesh.contract.files import StateReply, StateRequest
from agentmesh.contract.protocol import (
    STORAGE_REFUSED,
    Ask,
    Decided,
    Delivery,
    DurableDelivery,
    Failure,
    FailureCode,
    Manage,
    Managed,
    Refused,
    Request,
    Response,
    Send,
    SendReceipt,
    Sent,
    StorageRefused,
    Wait,
    WaitReply,
)
from agentmesh.contract.storage import STATE_TIMEOUT
from agentmesh.contract.team import MANAGEMENT_TIMEOUT

_WRONG_FRAME = "sidecar replied with the wrong frame type"

type Reply = Sent | Delivery | Managed | Decided | StateReply


@dataclass(frozen=True, slots=True)
class PendingRequest[T: Reply]:
    """A dispatched request awaiting a matching reply."""

    reply_type: type[T]
    outcome: asyncio.Future[Response | BridgeError]
    trace_id: UUID | None
    operation_id: UUID | None

    def validate_reply(self, reply: Response) -> None:
        """Retire the connection on mismatched frames before waking any waiter."""
        match reply:
            case Failure():
                return
            case DurableDelivery() if self.reply_type is Delivery:
                return
            case StorageRefused() if self.reply_type is Sent:
                self._validate_send(reply)
            case _ if not isinstance(reply, self.reply_type):
                raise BridgeProtocolError(_WRONG_FRAME)
            case Sent(receipt=receipt):
                self._validate_send(receipt)
            case StateReply():
                self._validate_operation(reply.operation_id, "state")
            case Decided():
                self._validate_operation(reply.receipt.operation_id, "approval")
            case Managed():
                self._validate_operation(reply.receipt.operation_id, "management")

    def _validate_operation(self, operation: UUID | None, kind: str) -> None:
        if operation != self.operation_id:
            raise BridgeProtocolError(f"wrong {kind} receipt")

    def _validate_send(self, receipt: SendReceipt | Refused | StorageRefused) -> None:
        if (
            isinstance(receipt, SendReceipt)
            and self.trace_id is not None
            and receipt.trace_id != self.trace_id
        ):
            raise BridgeProtocolError("sidecar returned a different trace ID")
        if receipt.operation_id != self.operation_id:
            raise BridgeProtocolError("sidecar returned a different operation ID")

    def resolve(self, reply: Response | BridgeError) -> T:
        """Translate a validated response in the caller's task."""
        match reply:
            case BridgeError():
                error = type(reply)(str(reply))
                if self.reply_type is Sent:
                    raise SendUnconfirmed(error, self.trace_id, self.operation_id)
                raise error
            case Failure():
                raise RemoteFailure(
                    reply.code, reply.detail, reply.trace_id or self.trace_id
                )
            case StorageRefused():
                raise RemoteFailure(
                    FailureCode.STORAGE_REFUSED,
                    STORAGE_REFUSED,
                    reply.trace_id,
                    message_id=reply.message_id,
                    operation_id=reply.operation_id,
                )
            case DurableDelivery():
                reply = Delivery(id=reply.id, message=reply.message)
        if not isinstance(reply, self.reply_type):
            raise BridgeProtocolError(_WRONG_FRAME)
        return reply


def reply_delay(request: Request) -> float:
    match request:
        case Wait() | WaitReply():
            return request.timeout
        case StateRequest():
            return STATE_TIMEOUT
        case Manage():
            return MANAGEMENT_TIMEOUT
        case Ask():
            return APPROVAL_TIMEOUT
        case Send():
            return 0
