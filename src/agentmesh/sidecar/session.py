"""Serve one bridge connection and share deliveries across an agent's sockets."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass

from agentmesh.bus.client import Connection
from agentmesh.bus.errors import (
    BusError,
    ConnectionClosed,
    InvalidSubject,
    PayloadTooLarge,
)
from agentmesh.contract.envelope import Envelope, encode_envelope
from agentmesh.contract.errors import ContractError, ProtocolError, SendRefused
from agentmesh.contract.protocol import (
    FRAME_END,
    MAX_FRAME_BYTES,
    Delivery,
    Failure,
    FailureCode,
    Send,
    Sent,
    Wait,
    decode_request,
    encode_frame,
)
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.wire import MAX_COUNT, UnknownFields


class AgentLink:
    """Own an agent's publish path and its single shared inbox slot."""

    def __init__(
        self, contract: SpawnContract, bus: Connection, unknown_fields: UnknownFields
    ) -> None:
        self._contract = contract
        self._bus = bus
        self.unknown_fields = unknown_fields
        self.inbox: Envelope | None = None
        self._room = asyncio.Event()
        self._room.set()
        self.listeners: set[asyncio.Event] = set()
        self._hops = 0

    async def stage(self, envelope: Envelope) -> None:
        """Keep a delivery until a live session submits it to its socket."""
        while self.inbox is not None:
            await self._room.wait()
        self._room.clear()
        self.inbox = envelope
        for listener in self.listeners:
            listener.set()

    def delivered(self, envelope: Envelope) -> None:
        """Commit the submitted delivery and advance the agent's hop baseline."""
        self._hops = min(envelope.hops + 1, MAX_COUNT)
        self.inbox = None
        self._room.set()

    async def send(self, request: Send) -> Sent | Failure:
        """Publish one authorized envelope and confirm it with a broker round trip."""
        try:
            subject = self._contract.send_subject(request.target)
            envelope = Envelope(
                sender=self._contract.name,
                target=subject,
                payload=request.payload,
                done=request.done,
                hops=self._hops,
            )
            payload = encode_envelope(envelope)
        except SendRefused:
            return _failure(request.id, FailureCode.SEND_REFUSED, "send target refused")
        except ContractError, ProtocolError:
            return _failure(
                request.id, FailureCode.INVALID_REQUEST, "invalid target or payload"
            )

        try:
            await self._bus.publish(subject, payload)
        except PayloadTooLarge:
            return _failure(
                request.id, FailureCode.INVALID_REQUEST, "payload exceeds broker limit"
            )
        except InvalidSubject, ConnectionClosed:
            return _failure(
                request.id, FailureCode.INTERNAL, "broker unavailable for send"
            )

        await self._bus.flush()
        return Sent(id=request.id, message_id=envelope.id)


class FrameQueue[T]:
    """Bound queued frames by bytes, excluding the frame a worker has taken."""

    def __init__(self) -> None:
        self._queue: asyncio.Queue[tuple[T, int]] = asyncio.Queue()
        self._size = 0

    def put(self, item: T, size: int) -> None:
        if self._size + size > MAX_FRAME_BYTES:
            raise asyncio.QueueFull
        self._size += size
        self._queue.put_nowait((item, size))

    async def take(self) -> T:
        return self._consume(await self._queue.get())

    def take_nowait(self) -> T | None:
        if self._queue.empty():
            return None
        return self._consume(self._queue.get_nowait())

    def _consume(self, entry: tuple[T, int]) -> T:
        item, size = entry
        self._size -= size
        self._queue.task_done()
        return item


@dataclass
class PendingWait:
    """A wait that is still eligible for delivery on this socket."""

    request: Wait
    deadline: float | None
    timer: asyncio.TimerHandle | None
    empty_poll: bool


class Session:
    """Read independently of broker flush and serialize every socket write."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        link: AgentLink,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._link = link
        self._send_queue: FrameQueue[Send] = FrameQueue()
        self._replies: FrameQueue[tuple[int, bytes]] = FrameQueue()
        self._active: set[int] = set()
        self._wake = asyncio.Event()
        self._wait: PendingWait | None = None

    async def run(self) -> None:
        """Serve until this peer disconnects or the service stops."""
        self._link.listeners.add(self._wake)
        try:
            async with asyncio.TaskGroup() as group:
                sends = group.create_task(self._send())
                writes = group.create_task(self._write())
                try:
                    await self._read()
                finally:
                    self._writer.transport.abort()
                    sends.cancel()
                    writes.cancel()
        finally:
            self._link.listeners.remove(self._wake)
            self._clear_wait()
            with suppress(OSError):
                await self._writer.wait_closed()

    async def _read(self) -> None:
        try:
            while not self._writer.is_closing():
                data = await self._reader.readuntil(FRAME_END)
                request = decode_request(data, self._link.unknown_fields)
                if request.id in self._active:
                    raise ProtocolError("active request ID reused")
                self._active.add(request.id)
                match request:
                    case Send():
                        self._send_queue.put(request, len(data))
                    case Wait():
                        self._register_wait(request)
        except asyncio.IncompleteReadError as error:
            if error.partial:
                self._invalid_frame()
        except asyncio.LimitOverrunError, ProtocolError:
            self._invalid_frame()
        except OSError, asyncio.QueueFull:
            return

    def _invalid_frame(self) -> None:
        # Do not append to a stalled reply or drain an unresponsive peer.
        if (
            not self._writer.is_closing()
            and not self._writer.transport.get_write_buffer_size()
        ):
            with suppress(OSError):
                self._writer.write(
                    encode_frame(
                        _failure(
                            None, FailureCode.INVALID_REQUEST, "invalid request frame"
                        )
                    )
                )

    def _register_wait(self, request: Wait) -> None:
        if self._wait is not None:
            self._reply(
                _failure(
                    request.id, FailureCode.INVALID_REQUEST, "a wait is already pending"
                )
            )
            return
        deadline = None
        timer = None
        if request.timeout:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + request.timeout
            timer = loop.call_at(deadline, self._expire_wait)
        empty_poll = request.timeout == 0 and self._link.inbox is None
        self._wait = PendingWait(request, deadline, timer, empty_poll)
        self._wake.set()

    def _expire_wait(self) -> None:
        if self._wait is not None:
            self._wait.deadline = 0
            self._wake.set()

    def _clear_wait(self) -> None:
        if self._wait is not None and self._wait.timer is not None:
            self._wait.timer.cancel()
        self._wait = None

    async def _send(self) -> None:
        try:
            while not self._writer.is_closing():
                request = await self._send_queue.take()
                if self._reader.at_eof() or self._writer.is_closing():
                    return
                response = await self._link.send(request)
                self._reply(response)
        except BusError, OSError, asyncio.QueueFull:
            # Losing the flush after publication leaves the send unconfirmed.
            self._writer.transport.abort()

    def _reply(self, response: Sent | Failure) -> None:
        assert response.id is not None
        frame = encode_frame(response)
        self._replies.put((response.id, frame), len(frame))
        self._wake.set()

    async def _write(self) -> None:
        try:
            while True:
                await self._wake.wait()
                self._wake.clear()
                while (
                    not self._reader.at_eof()
                    and not self._writer.is_closing()
                    and self._write_ready()
                ):
                    await self._writer.drain()
        except OSError:
            self._writer.transport.abort()

    def _write_ready(self) -> bool:
        reply = self._replies.take_nowait()
        if reply is not None:
            request_id, frame = reply
            self._writer.write(frame)
            self._active.remove(request_id)
            return True
        pending = self._wait
        if pending is None:
            return False
        expired = (
            pending.deadline is not None
            and asyncio.get_running_loop().time() >= pending.deadline
        )
        envelope = None if expired or pending.empty_poll else self._link.inbox
        if envelope is None and not expired and pending.request.timeout != 0:
            return False

        request_id = pending.request.id
        self._writer.write(encode_frame(Delivery(id=request_id, message=envelope)))
        # asyncio can close the transport on a synchronous write error without raising.
        if self._writer.is_closing():
            return False
        if envelope is not None:
            self._link.delivered(envelope)
        self._active.remove(request_id)
        self._clear_wait()
        return True


def _failure(request_id: int | None, code: FailureCode, detail: str) -> Failure:
    return Failure(id=request_id, code=code, detail=detail)
