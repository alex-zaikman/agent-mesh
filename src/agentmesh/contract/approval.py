"""One explicit request for owner consent inside a delivery."""

from __future__ import annotations

from enum import StrEnum
from uuid import UUID

from agentmesh.contract.team import Label, Mutation
from agentmesh.contract.wire import WireModel

APPROVAL_TOOL = "request_approval"
APPROVAL_OPTION = "--approvals"
APPROVAL_TIMEOUT = 45
MAX_PENDING = 8


class Proposal(Mutation):
    action: Label
    target: Label
    reason: Label


class Verdict(StrEnum):
    APPROVED = "approved"
    DENIED = "denied"
    EXPIRED = "expired"
    UNAVAILABLE = "unavailable"


class Consent(WireModel):
    operation_id: UUID
    result: Verdict
