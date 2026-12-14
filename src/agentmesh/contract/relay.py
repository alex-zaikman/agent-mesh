"""Frame private relay setup and the sole admitted start before bridge traffic."""

from __future__ import annotations

from enum import IntEnum
from struct import Struct
from typing import Literal
from uuid import UUID

from pydantic import Field, field_validator

from agentmesh.contract.protocol import FRAME_END, encode_line
from agentmesh.contract.trace import DeliveryContext
from agentmesh.contract.wire import WireModel

SOCKET_ENV = "AGENTMESH_SOCKET"
GUEST_PYTHON = "/usr/local/agentmesh/bin/python3"
RELAY_COMMAND = (GUEST_PYTHON, "-I", "-m", "agentmesh.bridge.relay")
IDLE_ARGUMENT = "idle"
IDLE_COMMAND = (*RELAY_COMMAND, IDLE_ARGUMENT)
CHUNK_SIZE = 64 * 1024


class RelayExit(IntEnum):
    LAUNCH = 1
    INPUT = 2
    CHILD = 3
    TRANSPORT = 4


class Exchanges:
    """Count complete request lines until their replies cross the transport."""

    def __init__(self) -> None:
        self.pending = 0
        self.request_partial = self.reply_partial = False

    @property
    def complete(self) -> bool:
        return not (self.pending or self.request_partial or self.reply_partial)

    def received(self, data: bytes) -> None:
        self.request_partial = not data.endswith(FRAME_END)
        self.pending += data.count(FRAME_END)

    def answered(self, data: bytes) -> None:
        self.reply_partial = not data.endswith(FRAME_END)
        self.pending -= data.count(FRAME_END)


class Setup(WireModel):
    version: Literal[1] = 1
    challenge: UUID
    argv: tuple[str, ...] = Field(strict=False)

    @field_validator("argv")
    @classmethod
    def valid_command(cls, argv: tuple[str, ...]) -> tuple[str, ...]:
        if (
            not argv
            or not argv[0].startswith("/")
            or any("\x00" in arg for arg in argv)
        ):
            raise ValueError("expected absolute executable and literal arguments")
        return argv

    @property
    def probe(self) -> bytes:
        return self.challenge.hex.encode() + FRAME_END


class Start(WireModel):
    challenge: UUID
    delivery: DeliveryContext
    correlation_id: UUID
    payload: str

    @property
    def admitted(self) -> bytes:
        return self.challenge.bytes


def record(value: Setup | Start) -> bytes:
    return encode_line(value)


VSOCK_PORT = 5000
VM_HEADER = Struct("!BBI")
VM_VERSION = 1


def packet(data: bytes) -> bytes:
    if not 0 < len(data) <= CHUNK_SIZE:
        raise ValueError("invalid relay chunk")
    return VM_HEADER.pack(VM_VERSION, 0, len(data)) + data


def terminal(status: int) -> bytes:
    if status:
        RelayExit(status)
    return VM_HEADER.pack(VM_VERSION, 1, status)


def header(raw: bytes) -> tuple[bool, int]:
    version, kind, value = VM_HEADER.unpack(raw)
    if version != VM_VERSION or kind not in (0, 1):
        raise ValueError("unknown relay header")
    if kind:
        if value:
            RelayExit(value)
    elif not 0 < value <= CHUNK_SIZE:
        raise ValueError("invalid relay length")
    return bool(kind), value
