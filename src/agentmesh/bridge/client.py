"""Correlate requests and replies on one Unix connection to a sidecar."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID, uuid7

from pydantic import BaseModel

from agentmesh.bridge.errors import (
    BridgeClosed,
    BridgeError,
    BridgeProtocolError,
    RemoteFailure,
    SendUnconfirmed,
    WaitPending,
)
from agentmesh.contract.envelope import Envelope
from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.protocol import (
    FRAME_END,
    MAX_FRAME_BYTES,
    Delivery,
    Failure,
    Response,
    Send,
    SendReceipt,
    Sent,
    Wait,
    decode_response,
    encode_frame,
)
from agentmesh.contract.wire import MAX_COUNT
from agentmesh.logs.context import (
    correlation,
    current_correlation_id,
    without_request_context,
)
from agentmesh.settings.wire import WireSettings

logger = logging.getLogger(__name__)


@dataclass
class PendingRequest:
    """A dispatched request and the only reply kind that can satisfy it."""

    reply_type: type[Sent | Delivery]
    outcome: asyncio.Future[Response | BridgeError]
    correlation_id: UUID | None


class BridgeClient:
    """Send text and wait for deliveries on one sidecar connection."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        settings: WireSettings,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._settings = settings
        self._writes = asyncio.Lock()
        self._pending: dict[int, PendingRequest] = {}
        self._next_id = 0
        self._waiting = False
        self._terminal: BridgeError | None = None
        self._cleanup: asyncio.Task[None] | None = None
        self._receive = asyncio.create_task(
            self._receive_replies(), context=without_request_context()
        )

    @classmethod
    async def open(cls, path: str | Path, *, settings: WireSettings) -> BridgeClient:
        """Open a Unix socket using a snapshot of the process wire settings."""
        try:
            async with asyncio.timeout(settings.io_timeout):
                reader, writer = await asyncio.open_unix_connection(
                    path, limit=MAX_FRAME_BYTES
                )
        except OSError:
            raise BridgeClosed("could not connect to the sidecar") from None
        return cls(reader, writer, settings)

    @property
    def closed(self) -> bool:
        """Report whether the connection has stopped accepting requests."""
        return self._terminal is not None

    async def send(
        self,
        target: str,
        payload: str,
        *,
        done: bool = False,
        correlation_id: UUID | None = None,
    ) -> SendReceipt:
        """Send text through the sidecar and return its receipt."""
        request = Send(
            id=self._allocate_id(),
            target=target,
            payload=payload,
            done=done,
            correlation_id=correlation_id
            if correlation_id is not None
            else current_correlation_id() or uuid7(),
        )
        with correlation(request.correlation_id):
            return (await self._exchange(request, Sent)).receipt

    async def send_model(
        self,
        target: str,
        model: BaseModel,
        *,
        done: bool = False,
        correlation_id: UUID | None = None,
    ) -> SendReceipt:
        """Serialize a model as text and send it through the sidecar."""
        return await self.send(
            target, model.model_dump_json(), done=done, correlation_id=correlation_id
        )

    async def wait(self, timeout: float | None = None) -> Envelope | None:
        """Wait for the next delivery, or return None on a sidecar timeout."""
        self._require_open()
        if self._waiting:
            raise WaitPending(
                "Finish or cancel the existing wait before starting another."
            )
        request = Wait(
            id=self._allocate_id(),
            timeout=self._settings.wait_timeout if timeout is None else timeout,
        )
        self._waiting = True
        try:
            return (await self._exchange(request, Delivery)).message
        finally:
            self._waiting = False

    @asynccontextmanager
    async def receive(
        self, timeout: float | None = None
    ) -> AsyncGenerator[Envelope | None]:
        """Bind a received message for the duration of its processing."""
        message = await self.wait(timeout)
        if message is None:
            yield None
            return
        with correlation(message.correlation_id, message_id=message.id):
            yield message

    async def close(self) -> None:
        """Close the socket and join its cleanup."""
        await asyncio.shield(self._retire(BridgeClosed("sidecar connection closed")))

    def _require_open(self) -> None:
        if self._terminal is not None:
            raise type(self._terminal)(str(self._terminal))

    def _allocate_id(self) -> int:
        self._require_open()
        if self._next_id > MAX_COUNT:
            failure = BridgeClosed("sidecar request IDs exhausted")
            self._retire(failure)
            raise failure
        request_id = self._next_id
        self._next_id += 1
        return request_id

    async def _exchange[Reply: (Sent, Delivery)](
        self, request: Send | Wait, reply_type: type[Reply]
    ) -> Reply:
        frame = encode_frame(request)
        correlation_id = request.correlation_id if isinstance(request, Send) else None
        outcome: asyncio.Future[Response | BridgeError] | None = None
        try:
            deadline = asyncio.get_running_loop().time() + self._settings.io_timeout
            async with asyncio.timeout_at(deadline), self._writes:
                self._require_open()
                outcome = asyncio.get_running_loop().create_future()
                self._pending[request.id] = PendingRequest(
                    reply_type,
                    outcome,
                    correlation_id,
                )
                try:
                    self._writer.write(frame)
                    await self._writer.drain()
                except OSError:
                    self._retire(BridgeClosed("sidecar connection lost while writing"))
            delay = request.timeout if isinstance(request, Wait) else 0
            async with asyncio.timeout_at(deadline + delay):
                reply = await asyncio.shield(outcome)
        except TimeoutError:
            if outcome is None:
                raise BridgeClosed("sidecar write admission timed out") from None
            if not outcome.done():
                self._retire(BridgeClosed("sidecar request timed out after dispatch"))
            reply = outcome.result()
        except asyncio.CancelledError:
            if outcome is not None and not outcome.done():
                self._retire(BridgeClosed("sidecar request cancelled after dispatch"))
            raise
        if isinstance(reply, BridgeError):
            if isinstance(request, Send):
                raise SendUnconfirmed(type(reply)(str(reply)), correlation_id)
            raise type(reply)(str(reply))
        if isinstance(reply, Failure):
            raise RemoteFailure(
                reply.code,
                reply.detail,
                correlation_id,
            )
        assert isinstance(reply, reply_type)
        return reply

    async def _receive_replies(self) -> None:
        try:
            while True:
                line = await self._reader.readuntil(FRAME_END)
                reply = decode_response(line, self._settings.unknown_fields)
                self._deliver(reply)
        except asyncio.IncompleteReadError as error:
            reason = (
                BridgeProtocolError("sidecar closed mid-frame")
                if error.partial
                else BridgeClosed("sidecar closed the connection")
            )
        except asyncio.LimitOverrunError:
            reason = BridgeProtocolError("sidecar frame exceeds the byte limit")
        except ProtocolError:
            reason = BridgeProtocolError("invalid sidecar reply frame")
        except BridgeProtocolError as error:
            reason = error
        except OSError:
            reason = BridgeClosed("sidecar connection lost while reading")
        self._retire(reason)

    def _deliver(self, reply: Response) -> None:
        if reply.id is None:
            return
        pending = self._pending.get(reply.id)
        if pending is None:
            raise BridgeProtocolError("sidecar replied to an unknown request")
        if not isinstance(reply, (Failure, pending.reply_type)):
            raise BridgeProtocolError("sidecar replied with the wrong frame type")
        if (
            isinstance(reply, Sent)
            and reply.receipt.correlation_id != pending.correlation_id
        ):
            raise BridgeProtocolError("sidecar returned a different correlation ID")
        del self._pending[reply.id]
        # The waiter resumes in its own task context. The response carries the IDs.
        pending.outcome.set_result(reply)

    def _retire(self, reason: BridgeError) -> asyncio.Task[None]:
        if self._cleanup is None:
            self._terminal = reason
            if isinstance(reason, BridgeProtocolError):
                logger.warning("Sidecar connection retired: %s", reason)
            for pending in self._pending.values():
                pending.outcome.set_result(reason)
            self._pending.clear()
            self._writer.transport.abort()
            self._cleanup = asyncio.create_task(
                self._finish_close(), context=without_request_context()
            )
        return self._cleanup

    async def _finish_close(self) -> None:
        self._receive.cancel()
        with suppress(asyncio.CancelledError):
            await self._receive
        with suppress(OSError, TimeoutError):
            async with asyncio.timeout(self._settings.io_timeout):
                await self._writer.wait_closed()


@asynccontextmanager
async def connect(path: str | Path) -> AsyncGenerator[BridgeClient]:
    """Open an agent's sidecar socket and close it on exit."""
    client = await BridgeClient.open(path, settings=WireSettings())
    try:
        yield client
    finally:
        await client.close()


def parse_payload[Model: BaseModel](
    message: Envelope, model_type: type[Model]
) -> Model:
    """Validate a delivered text payload using the caller's model."""
    return model_type.model_validate_json(message.payload)
