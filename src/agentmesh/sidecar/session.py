"""Serve one Unix bridge connection."""

from __future__ import annotations

import asyncio
from contextlib import suppress

from agentmesh.bus.errors import BusError
from agentmesh.contract.envelope import Envelope
from agentmesh.contract.errors import ProtocolError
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
from agentmesh.sidecar.link import AgentLink

INVALID_FRAME = Failure(
    id=None, code=FailureCode.INVALID_REQUEST, detail="invalid request frame"
)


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
        try:
            with self._link.listen(self._wake):
                await self._serve_requests()
        finally:
            self._clear_wait()
            with suppress(OSError):
                await self._writer.wait_closed()

    async def _serve_requests(self) -> None:
        async with asyncio.TaskGroup() as group:
            sends = group.create_task(self._send())
            writes = group.create_task(self._write())
            try:
                await self._read()
            finally:
                self._writer.transport.abort()
                sends.cancel()
                writes.cancel()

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
                self._writer.write(encode_frame(INVALID_FRAME))

    def _register_wait(self, request: Wait) -> None:
        if self._wait is not None:
            self._reply(
                Failure(
                    id=request.id,
                    code=FailureCode.INVALID_REQUEST,
                    detail="a wait is already pending",
                )
            )
            return
        self._wait = PendingWait(request, self._wake, empty=self._link.inbox is None)
        self._wake.set()

    def _clear_wait(self) -> None:
        if self._wait is not None:
            self._wait.cancel()
            self._wait = None

    async def _send(self) -> None:
        try:
            while not self._writer.is_closing():
                request = await self._send_queue.take()
                if not self._connected():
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

    def _connected(self) -> bool:
        return not self._reader.at_eof() and not self._writer.is_closing()

    async def _write(self) -> None:
        try:
            while True:
                await self._wake.wait()
                self._wake.clear()
                while self._connected() and self._submit_next_reply():
                    await self._writer.drain()
        except OSError:
            self._writer.transport.abort()

    def _submit_next_reply(self) -> bool:
        reply = self._replies.take_nowait()
        if reply is not None:
            request_id, frame = reply
            self._writer.write(frame)
            self._active.remove(request_id)
            return True
        return self._submit_delivery()

    def _submit_delivery(self) -> bool:
        pending = self._wait
        if pending is None:
            return False
        delivery = pending.delivery(self._link.inbox)
        if delivery is None:
            return False
        self._writer.write(encode_frame(delivery))
        # asyncio can close the transport on a synchronous write error without raising.
        if self._writer.is_closing():
            return False
        if delivery.message is not None:
            self._link.delivered(delivery.message)
        self._active.remove(delivery.id)
        self._clear_wait()
        return True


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


class PendingWait:
    """Own one wait's deadline and decide when a delivery is ready."""

    def __init__(self, request: Wait, wake: asyncio.Event, *, empty: bool) -> None:
        self.request = request
        self._wake = wake
        self._empty_poll = request.timeout == 0 and empty
        self._timer: asyncio.TimerHandle | None = None
        self._deadline: float | None = None
        if request.timeout:
            loop = asyncio.get_running_loop()
            self._deadline = loop.time() + request.timeout
            self._timer = loop.call_at(self._deadline, self._expire)

    def _expire(self) -> None:
        self._deadline = 0
        self._wake.set()

    def cancel(self) -> None:
        if self._timer is not None:
            self._timer.cancel()

    def delivery(self, inbox: Envelope | None) -> Delivery | None:
        """Return the reply to submit, or None while the wait is pending."""
        expired = (
            self._deadline is not None
            and asyncio.get_running_loop().time() >= self._deadline
        )
        if expired or self._empty_poll:
            return Delivery(id=self.request.id, message=None)
        if inbox is None and self.request.timeout != 0:
            return None
        return Delivery(id=self.request.id, message=inbox)
