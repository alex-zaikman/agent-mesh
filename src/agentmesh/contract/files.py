"""Closed storage arguments shared by bridge frames and MCP schemas."""

from __future__ import annotations

from base64 import b64decode, b64encode
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AfterValidator, Field, model_validator

from agentmesh.contract.storage import BLOCK_BYTES, Name, Op, Status
from agentmesh.contract.trace import TraceId
from agentmesh.contract.wire import Count, WireModel


def unpack(value: str) -> bytes:
    data = b64decode(value, validate=True)
    if len(data) > BLOCK_BYTES or pack(data) != value:
        raise ValueError("invalid block")
    return data


def pack(data: bytes) -> str:
    return b64encode(data).decode("ascii")


def _block(value: str) -> str:
    unpack(value)
    return value


Block = Annotated[
    str, Field(max_length=4 * ((BLOCK_BYTES + 2) // 3)), AfterValidator(_block)
]


def _revision(value: str) -> str:
    if int(value) >= 1 << 64:
        raise ValueError("revision exceeds unsigned range")
    return value


Revision = Annotated[
    str, Field(pattern=r"^[1-9][0-9]{0,19}$"), AfterValidator(_revision)
]
Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]


class Key(WireModel):
    bucket: Name
    key: Name


class Put(Key):
    data: Block
    expected: Revision | Literal["0"] | None = None


class Lease(Key):
    acquisition: UUID
    revision: Revision


class Upload(WireModel):
    bucket: Name
    size: Count
    digest: Digest


class Reference(Upload):
    object_id: UUID


class Handle(WireModel):
    handle: UUID


class Offset(Handle):
    offset: Count


class Chunk(Offset):
    data: Block


type Arguments = Put | Lease | Key | Reference | Upload | Chunk | Offset | Handle

ARGUMENTS: dict[Op, type[Arguments]] = {
    Op.GET: Key,
    Op.PUT: Put,
    Op.OPEN: Key,
    Op.NEXT: Handle,
    Op.CLOSE: Handle,
    Op.ACQUIRE: Key,
    Op.RENEW: Lease,
    Op.RELEASE: Lease,
    Op.UPLOAD: Upload,
    Op.WRITE: Chunk,
    Op.COMMIT: Offset,
    Op.DOWNLOAD: Reference,
    Op.READ: Offset,
    Op.FINISH: Offset,
    Op.ABORT: Handle,
}


class StateRequest(WireModel):
    type: Literal["state"] = "state"
    id: Count
    operation_id: UUID
    op: Op
    arguments: Arguments

    @model_validator(mode="after")
    def check_arguments(self) -> StateRequest:
        if type(self.arguments) is not ARGUMENTS[self.op]:
            raise ValueError("wrong state arguments")
        return self


class Result(WireModel):
    status: Status = Status.OK
    revision: Revision | None = None
    data: Block | None = None
    acquisition: UUID | None = None
    handle: UUID | None = None
    offset: Count | None = None
    reference: Reference | None = None


class StateReply(WireModel):
    type: Literal["state_result"] = "state_result"
    id: Count
    trace_id: TraceId
    operation_id: UUID
    op: Op
    result: Result
