"""Bounded control records for an owned daemon's stdio channel."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Callable
from enum import StrEnum
from socket import MSG_PEEK, socket

from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES
from agentmesh.contract.trace import WAKE_CORRELATION_FIELD, WAKE_DELIVERY_FIELD
from agentmesh.logs.context import current_correlation_id, current_delivery

CHANNEL_CLOSED = "control channel closed"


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
    correlation_id = current_correlation_id()
    delivery = current_delivery()
    if len(payload) <= MAX_ENVELOPE_BYTES:
        try:
            data = (
                json.dumps(
                    {
                        "type": Record.WAKE,
                        "id": turn,
                        "payload": payload,
                        **(
                            {WAKE_DELIVERY_FIELD: delivery.model_dump(mode="json")}
                            if delivery
                            else {}
                        ),
                        WAKE_CORRELATION_FIELD: str(correlation_id)
                        if correlation_id is not None
                        else None,
                    },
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


class ChannelProtocol(asyncio.StreamReaderProtocol):
    """Track incoming data and EOF between reads."""

    def __init__(
        self, reader: asyncio.StreamReader, on_input: Callable[[], None]
    ) -> None:
        super().__init__(reader)
        self._on_input = on_input
        self.unread_bytes = 0
        self.read_closed = False

    def data_received(self, data: bytes) -> None:
        super().data_received(data)
        self.unread_bytes += len(data)
        self._on_input()

    def eof_received(self) -> bool | None:
        keep_open = super().eof_received()
        self._end_reading()
        return keep_open

    def connection_lost(self, exc: Exception | None) -> None:
        super().connection_lost(exc)
        self._end_reading()

    def _end_reading(self) -> None:
        if not self.read_closed:
            self.read_closed = True
            self._on_input()


class Channel:
    """Own the runtime endpoint after asyncio takes the socket."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        protocol: ChannelProtocol,
        endpoint: socket,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._protocol = protocol
        self._endpoint = endpoint

    def input_fault(self) -> str | None:
        """Detect data or EOF while the protocol has no reply pending."""
        unsolicited = "unsolicited daemon reply"
        if self._protocol.unread_bytes:
            return unsolicited
        if self._protocol.read_closed:
            return CHANNEL_CLOSED

        # A wake can run before the selector delivers data already at the socket.
        # Peek without consuming it or taking ownership back from the transport.
        try:
            waiting = self._endpoint.recv(1, MSG_PEEK)
        except BlockingIOError:
            return None
        except OSError:
            return CHANNEL_CLOSED
        return unsolicited if waiting else CHANNEL_CLOSED

    @classmethod
    async def open(cls, endpoint: socket, on_input: Callable[[], None]) -> Channel:
        """Attach streams to the runtime endpoint."""
        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader(limit=MAX_ENVELOPE_BYTES - 1)
        protocol = ChannelProtocol(reader, on_input)
        transport, _ = await loop.create_connection(lambda: protocol, sock=endpoint)
        return cls(
            reader,
            asyncio.StreamWriter(transport, protocol, reader, loop),
            protocol,
            endpoint,
        )

    async def send(self, data: bytes) -> None:
        """Write a prevalidated wake and wait for flow control."""
        self._writer.write(data)
        await self._writer.drain()

    async def expect(self, kind: Record, turn: int | None = None) -> None:
        """Read exactly the expected reply, including its turn ID."""
        try:
            data = await self._reader.readuntil()
        except asyncio.IncompleteReadError:
            raise ChannelError(CHANNEL_CLOSED) from None
        except asyncio.LimitOverrunError:
            raise ChannelError("reply exceeds the byte limit") from None
        self._protocol.unread_bytes -= len(data)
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
