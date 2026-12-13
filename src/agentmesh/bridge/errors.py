"""Failures reported by the agent's connection to its sidecar."""

from __future__ import annotations

from uuid import UUID

from agentmesh.contract.protocol import FailureCode


class BridgeError(Exception):
    """A bridge operation could not complete."""


class BridgeClosed(BridgeError):
    """The sidecar connection is unavailable or closed."""


class BridgeProtocolError(BridgeError):
    """The peer broke the wire protocol and the connection was retired."""


class SendUnconfirmed(BridgeError):
    """A dispatched send lost its acknowledgement and may have published."""

    def __init__(
        self,
        reason: BridgeError,
        correlation_id: UUID | None = None,
        operation_id: UUID | None = None,
    ) -> None:
        self.operation_id = operation_id
        self.correlation_id = correlation_id
        self.reason = reason
        super().__init__(f"{reason}. The send may already have been published.")


class WaitPending(BridgeError):
    """This connection already has an outstanding wait."""


class RemoteFailure(BridgeError):
    """The sidecar refused or failed a specific request."""

    def __init__(
        self,
        code: FailureCode,
        detail: str,
        correlation_id: UUID | None = None,
        *,
        message_id: UUID | None = None,
        operation_id: UUID | None = None,
    ) -> None:
        self.operation_id = operation_id
        self.correlation_id = correlation_id
        self.message_id = message_id
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}")
