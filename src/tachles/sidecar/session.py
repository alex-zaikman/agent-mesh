"""Serve one Unix bridge connection."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import suppress

from tachles.bridge.errors import BridgeError
from tachles.bus.errors import BusError
from tachles.contract.approval import APPROVAL_TIMEOUT, MAX_PENDING
from tachles.contract.errors import ProtocolError
from tachles.contract.files import Result, StateReply, StateRequest
from tachles.contract.protocol import (
    FRAME_END,
    WAIT_REPLY_REQUIRES_LIVE,
    WAIT_REQUIRES_IDLE,
    Ask,
    Decided,
    Delivery,
    DurableDelivery,
    Failure,
    FailureCode,
    Manage,
    Managed,
    Request,
    Send,
    Sent,
    StorageRefused,
    Wait,
    WaitReply,
    decode_request,
    encode_frame,
)
from tachles.contract.storage import Status
from tachles.contract.team import MANAGEMENT_TIMEOUT
from tachles.contract.trace import new_trace_id
from tachles.logs.context import bind_trace
from tachles.sidecar.link import AgentLink, Settlement
from tachles.sidecar.management import ask, manage
from tachles.sidecar.processing import DeliveryScope
from tachles.sidecar.storage import Authority as StateAuthority
from tachles.sidecar.storage import StateSession, reply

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
        *,
        queue_bytes: int,
        state: StateAuthority | None = None,
        turn_live: Callable[[], bool] | None = None,
    ) -> None:
        self._state = StateSession(state) if state else None
        self._state_work: asyncio.Task[None] | None = None
        self._idle: asyncio.TimerHandle | None = None
        self._turn_live = turn_live
        self._reader = reader
        self._writer = writer
        self._link = link
        self._opening_wake = link.wake
        self._send_queue: FrameQueue[Send | Manage] = FrameQueue(queue_bytes)
        self._replies: FrameQueue[tuple[int, bytes]] = FrameQueue(queue_bytes)
        self._approvals: set[asyncio.Task[None]] = set()
        self._active: set[int] = set()
        self._wake = asyncio.Event()
        self._wait: PendingWait | None = None
        self._draining = False
        self._handoff = False

    def close(self) -> None:
        """Abort the transport and release any wait's dispatch priority."""
        self._writer.transport.abort()
        self._link.changed.set()

    async def run(self) -> None:
        """Serve until this peer disconnects or the service stops."""
        try:
            with self._link.listen(self._wake, self._eligible):
                await self._serve_requests()
        finally:
            self._clear_wait()
            if self._idle:
                self._idle.cancel()
            if self._state:
                await self._state.close()
            with suppress(OSError):
                await self._writer.wait_closed()

    async def _serve_requests(self) -> None:
        async with asyncio.TaskGroup() as group:
            sends = group.create_task(self._send())
            writes = group.create_task(self._write())
            try:
                await self._read(group)
            finally:
                self.close()
                if self._state_work:
                    self._state_work.cancel()
                sends.cancel()
                writes.cancel()
                for waiting in self._approvals:
                    waiting.cancel()

    async def _read(self, group: asyncio.TaskGroup) -> None:
        try:
            while not self._writer.is_closing():
                data = await self._reader.readuntil(FRAME_END)
                request = decode_request(data, self._link.unknown_fields)
                self._dispatch(request, len(data), group)
        except asyncio.IncompleteReadError as error:
            if self._turn_live is not None and (
                error.partial or self._active or self._draining
            ):
                raise ProtocolError("unfinished bridge exchange") from None
            if error.partial:
                self._invalid_frame()
        except asyncio.LimitOverrunError, ProtocolError:
            if self._turn_live is not None:
                raise
            self._invalid_frame()
        except OSError, asyncio.QueueFull:
            if self._turn_live is not None:
                raise
            return

    def _dispatch(self, request: Request, size: int, group: asyncio.TaskGroup) -> None:
        if request.id in self._active:
            raise ProtocolError("active request ID reused")
        self._active.add(request.id)
        if self._turn_live is not None and not self._matches_delivery(request):
            self._reject_request(request, "expected a send for the active delivery")
            return
        match request:
            case StateRequest():
                self._start_state(request, group)
            case Send() | Manage():
                self._send_queue.put(request, size)
            case Ask():
                self._start_approval(request, group)
            case Wait():
                self._register_wait(request)
            case WaitReply():
                self._register_wait_reply(request)

    def _matches_delivery(self, request: Request) -> bool:
        parent = self._opening_wake
        if isinstance(request, WaitReply):
            return parent is not None
        return (
            isinstance(request, Send)
            and parent is not None
            and request.conversation_id == parent.conversation_id
            and request.in_reply_to == parent.id
        )

    def _start_approval(self, request: Ask, group: asyncio.TaskGroup) -> None:
        if len(self._approvals) >= MAX_PENDING:
            self._reject_request(request, "too many pending approvals")
            return
        task = group.create_task(self._ask(request))
        self._approvals.add(task)
        task.add_done_callback(self._approvals.discard)

    def _start_state(self, request: StateRequest, group: asyncio.TaskGroup) -> None:
        if not self._state:
            self._reply(reply(request, Result(status=Status.DENIED)))
            return
        if self._state_work and not self._state_work.done():
            self._reply(reply(request, Result(status=Status.FULL)))
            return
        if self._idle:
            self._idle.cancel()
        self._state_work = group.create_task(self._operate(request, self._state))

    async def _operate(self, request: StateRequest, state: StateSession) -> None:
        try:
            with bind_trace(new_trace_id()):
                result = await state.execute(request)
                self._reply(reply(request, result))
            if state.active:
                timeout = state.auth.settings.state_idle_timeout
                self._idle = asyncio.get_running_loop().call_later(timeout, self.close)
        except OSError, BusError, ProtocolError, asyncio.QueueFull:
            self.close()

    def _invalid_frame(self) -> None:
        # Do not append to a stalled reply or drain an unresponsive peer.
        if (
            not self._writer.is_closing()
            and not self._writer.transport.get_write_buffer_size()
        ):
            with suppress(OSError):
                self._writer.write(encode_frame(INVALID_FRAME))

    def _register_wait(self, request: Wait) -> None:
        if not self._link.wait_allowed:
            self._reject_request(request, WAIT_REQUIRES_IDLE)
            return
        if self._wait is not None:
            self._reject_request(request, "a wait is already pending")
            return
        self._wait = PendingWait(
            request, self._wait_changed, empty=self._link.inbox is None
        )
        self._wait_changed()

    def _register_wait_reply(self, request: WaitReply) -> None:
        if self._link.durable:
            self._reject_request(request, WAIT_REPLY_REQUIRES_LIVE)
            return
        if self._wait is not None:
            self._reject_request(request, "a wait is already pending")
            return
        timeout = self._link.clamped_wait(request.timeout)
        pending = WaitReply(
            id=request.id, timeout=timeout, in_reply_to=request.in_reply_to
        )
        self._wait = PendingWait(
            pending,
            self._wait_changed,
            empty=self._link.matching(request.in_reply_to) is None,
        )
        self._wait_changed()

    def _reject_request(self, request: Request, detail: str) -> None:
        self._reply(
            Failure(id=request.id, code=FailureCode.INVALID_REQUEST, detail=detail)
        )

    def _wait_changed(self) -> None:
        self._wake.set()
        self._link.changed.set()

    def _clear_wait(self) -> None:
        if self._wait is not None:
            self._wait.cancel()
            self._wait = None
            self._link.changed.set()

    async def _send(self) -> None:
        try:
            while not self._writer.is_closing():
                request = await self._send_queue.take()
                if not self._connected():
                    return
                if isinstance(request, Manage):
                    async with asyncio.timeout(MANAGEMENT_TIMEOUT):
                        response = await manage(
                            request,
                            self._link.authority,
                            self._opening_wake,
                            lambda: (
                                self._link.wake is self._opening_wake
                                and self._connected()
                            ),
                        )
                else:
                    async with asyncio.timeout(self._link.io_timeout):
                        response = await self._link.send(request, self._turn_live)
                self._reply(response)
        except BridgeError, BusError, OSError, asyncio.QueueFull:
            if self._turn_live is not None:
                raise
            # Losing the flush after publication leaves the send unconfirmed.
            self.close()

    async def _ask(self, request: Ask) -> None:
        def current() -> bool:
            return self._link.wake is self._opening_wake and self._connected()

        try:
            async with asyncio.timeout(APPROVAL_TIMEOUT + self._link.io_timeout):
                self._reply(
                    await ask(
                        request, self._link.authority, self._opening_wake, current
                    )
                )
        except TimeoutError, asyncio.QueueFull:
            self.close()

    def _reply(
        self, response: StateReply | Decided | Managed | Sent | Failure | StorageRefused
    ) -> None:
        if response.id is None:
            raise ProtocolError("missing reply ID")
        frame = encode_frame(response)
        self._replies.put((response.id, frame), len(frame))
        self._wake.set()

    def _connected(self) -> bool:
        return not self._reader.at_eof() and not self._writer.is_closing()

    def _eligible(self) -> bool:
        return (
            self._wait is not None
            and self._wait.accepts_message()
            and not self._draining
            and self._connected()
        )

    async def _write(self) -> None:
        try:
            while True:
                await self._wake.wait()
                self._wake.clear()
                while self._connected():
                    with DeliveryScope(self._link.generation) as delivery:
                        if not await self._submit_next_reply(delivery):
                            break
                        await self._drain(delivery)
        except OSError:
            if self._turn_live is not None:
                raise
            self.close()

    async def _drain(self, scope: DeliveryScope) -> None:
        self._draining = True
        self._link.changed.set()
        try:
            async with asyncio.timeout(self._link.io_timeout):
                await self._writer.drain()
            scope.success = self._connected()
            if self._handoff and scope.success:
                self._link.settle(Settlement.ACK)
        finally:
            if self._handoff:
                self._link.settle(Settlement.LEAVE_PENDING)
                self._handoff = False
            self._draining = False
            self._link.changed.set()

    async def _submit_next_reply(self, scope: DeliveryScope) -> bool:
        reply = self._replies.take_nowait()
        if reply is not None:
            request_id, frame = reply
            self._writer.write(frame)
            self._active.remove(request_id)
            return True
        return await self._submit_delivery(scope)

    async def _submit_delivery(self, scope: DeliveryScope) -> bool:
        pending = self._wait
        if pending is None:
            return False
        request = pending.request
        matching = isinstance(request, WaitReply)
        if matching and self._link.durable:
            self._clear_wait()
            self._reject_request(request, WAIT_REPLY_REQUIRES_LIVE)
            return False
        if isinstance(request, WaitReply) and (
            detail := self._link.abandoned(request.in_reply_to)
        ):
            self._clear_wait()
            self._reply(
                Failure(id=request.id, code=FailureCode.INTERNAL, detail=detail)
            )
            return False
        if not matching and not self._link.wait_allowed:
            self._clear_wait()
            self._reject_request(request, WAIT_REQUIRES_IDLE)
            return False
        message = None
        item = (
            self._link.matching(request.in_reply_to)
            if isinstance(request, WaitReply)
            else self._link.inbox
        )
        if self._eligible() and item is not None:
            item._waiting_for = (
                request.in_reply_to if isinstance(request, WaitReply) else None
            )
            try:
                if isinstance(request, WaitReply):
                    async with self._link.awaiting_reply(request.in_reply_to):
                        message = await self._link.claim(
                            self._eligible, wake=False, item=item
                        )
                else:
                    message = await self._link.claim(
                        self._eligible, wake=False, item=item
                    )
            finally:
                item._waiting_for = None
            if message is None:
                return False
            scope.begin(item)
            self._link.observe_delivery(message)
        if (
            message is None
            and pending.accepts_message()
            and pending.request.timeout != 0
        ):
            return False
        self._handoff = message is not None and self._link.durable
        if self._handoff and message is not None:
            delivery = DurableDelivery(id=pending.request.id, message=message)
        else:
            delivery = Delivery(id=pending.request.id, message=message)
        try:
            self._writer.write(encode_frame(delivery))
            if self._writer.is_closing():
                return False
        finally:
            if self._handoff and self._writer.is_closing():
                self._link.settle(Settlement.LEAVE_PENDING)
        if message is not None:
            scope.attach()
        self._active.remove(delivery.id)
        self._clear_wait()
        return True


class FrameQueue[T]:
    """Bound queued frames by bytes, excluding the frame a worker has taken."""

    def __init__(self, max_bytes: int) -> None:
        self._max_bytes = max_bytes
        self._queue: asyncio.Queue[tuple[T, int]] = asyncio.Queue()
        self._size = 0

    def put(self, item: T, size: int) -> None:
        if self._size + size > self._max_bytes:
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

    def __init__(
        self, request: Wait | WaitReply, changed: Callable[[], None], *, empty: bool
    ) -> None:
        self.request = request
        self._empty_poll = request.timeout == 0 and empty
        self._timer: asyncio.TimerHandle | None = None
        self._deadline: float | None = None
        if request.timeout:
            loop = asyncio.get_running_loop()
            self._deadline = loop.time() + request.timeout
            self._timer = loop.call_at(self._deadline, changed)

    def cancel(self) -> None:
        if self._timer is not None:
            self._timer.cancel()

    def accepts_message(self) -> bool:
        """Return whether this wait can still take a delivery."""
        expired = (
            self._deadline is not None
            and asyncio.get_running_loop().time() >= self._deadline
        )
        return not expired and not self._empty_poll
