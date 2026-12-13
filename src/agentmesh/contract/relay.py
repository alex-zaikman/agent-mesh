"""Frame private relay setup and the sole admitted start before bridge traffic."""

from __future__ import annotations

from enum import IntEnum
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

    def received(self, data: bytes) -> None:
        self.pending += data.count(FRAME_END)

    def answered(self, data: bytes) -> None:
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
