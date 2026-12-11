"""Bounded control records for an owned daemon's stdio channel."""

from __future__ import annotations

import asyncio
import contextlib
import json
from enum import StrEnum
from socket import socket

from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES


class Record(StrEnum):
    """The daemon control record types."""

    READY = "ready"
    WAKE = "wake"
    ACCEPTED = "accepted"
    DONE = "done"


class ChannelError(Exception):
    """A missing, invalid, or out-of-order record."""


def encode_wake(turn: int, payload: str) -> bytes:
    """Encode a wake without exceeding the channel's byte budget."""
    if len(payload) <= MAX_ENVELOPE_BYTES:
        try:
            data = (
                json.dumps(
                    {"type": Record.WAKE, "id": turn, "payload": payload},
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode("utf-8")
                + b"\n"
            )
        except UnicodeEncodeError:
            raise ValueError("wake payload must be valid UTF-8") from None
        if len(data) <= MAX_ENVELOPE_BYTES:
            return data
    raise ValueError("wake record exceeds the byte limit")


class Channel:
    """Own the runtime endpoint after asyncio takes the socket."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self._reader = reader
        self._writer = writer

    @classmethod
    async def open(cls, endpoint: socket) -> Channel:
        """Attach streams to the runtime endpoint."""
        reader, writer = await asyncio.open_connection(
            sock=endpoint, limit=MAX_ENVELOPE_BYTES - 1
        )
        return cls(reader, writer)

    async def send(self, data: bytes) -> None:
        """Write a prevalidated wake and wait for flow control."""
        self._writer.write(data)
        await self._writer.drain()

    async def expect(self, kind: Record, turn: int | None = None) -> None:
        """Read exactly the expected reply, including its turn ID."""
        try:
            data = await self._reader.readuntil()
        except asyncio.IncompleteReadError:
            raise ChannelError("control channel closed") from None
        except asyncio.LimitOverrunError:
            raise ChannelError("reply exceeds the byte limit") from None
        try:
            value: object = json.loads(data.decode("utf-8"), object_pairs_hook=_object)
        except ValueError, RecursionError:
            raise ChannelError("malformed reply") from None
        expected: dict[str, str | int] = {"type": kind}
        if turn is not None:
            expected["id"] = turn
        if (
            not isinstance(value, dict)
            or (turn is not None and type(value.get("id")) is not int)
            or value != expected
        ):
            raise ChannelError(f"expected {kind} reply")

    async def close(self) -> None:
        """Abort buffered writes and wait for local socket closure."""
        self._writer.transport.abort()
        with contextlib.suppress(OSError):
            await self._writer.wait_closed()


def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate reply field")
    return value
