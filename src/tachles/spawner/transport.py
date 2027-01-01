"""Trusted host endpoints and mutually challenged Core NATS sessions."""

from __future__ import annotations

import asyncio
import logging
import re
import ssl
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from uuid import UUID, uuid4

from tachles.broker.leaf import MAX_LEASE, leaf
from tachles.bus.client import Connection, ConnectionState, Message, connect
from tachles.bus.errors import BusError
from tachles.contract.errors import ProtocolError
from tachles.contract.protocol import MAX_FRAME_BYTES
from tachles.contract.remote import (
    MAX_CALLS,
    Binding,
    Body,
    Cancel,
    Challenge,
    Echo,
    Goodbye,
    Packet,
    Request,
    Result,
    packet,
)
from tachles.contract.subjects import relay_subject
from tachles.contract.wire import encode

logger = logging.getLogger(__name__)

PROBES_PER_LEASE = 4


class RemoteUnavailable(Exception):
    """No confirmed outcome from this generation."""


def _check_hub(hub: str) -> None:
    if not re.fullmatch(r"[A-Za-z0-9.-]+:[0-9]{1,5}", hub):
        raise ValueError("invalid relay route")


def _password(path: Path) -> str:
    password = path.read_text().strip()
    if not password or not password.isprintable():
        raise ValueError("invalid relay configuration")
    return password


def direct_endpoint(
    hub: str, ca: Path, password_file: Path
) -> tuple[str, str, ssl.SSLContext]:
    """Load the current host credential and trust only the provisioned CA."""
    _check_hub(hub)
    return (
        "tls://" + hub,
        _password(password_file),
        ssl.create_default_context(cafile=str(ca)),
    )


@dataclass(frozen=True, kw_only=True)
class RemoteLink:
    host: str
    peer: str
    hub: str = field(repr=False)
    ca: Path
    password_file: Path = field(repr=False)
    leaf_binary: Path | None = None
    state_dir: Path | None = None
    lease: float = MAX_LEASE

    def __post_init__(self) -> None:
        relay_subject(self.host, self.peer)
        _check_hub(self.hub)
        if self.host == self.peer or not 0 < self.lease <= MAX_LEASE:
            raise ValueError("invalid relay route")

    @asynccontextmanager
    async def endpoint(self) -> AsyncGenerator[tuple[str, str, ssl.SSLContext | None]]:
        if self.leaf_binary:
            async with leaf(
                self.leaf_binary,
                self.hub,
                self.ca,
                self.host,
                self.peer,
                _password(self.password_file),
            ) as (url, local):
                yield url, local, None
        else:
            yield direct_endpoint(self.hub, self.ca, self.password_file)


def now() -> float:
    return asyncio.get_running_loop().time()


class Session:
    def __init__(
        self,
        link: RemoteLink,
        binding: Binding,
        handle: Callable[[Request], Awaitable[Result]],
    ) -> None:
        self.link = link
        self.binding = binding
        self.handle = handle
        self.generation = uuid4()
        self.peer: UUID | None = None
        self.connection: Connection
        self.closed = asyncio.Event()
        self.ready = asyncio.Event()
        self.mutual = asyncio.Event()
        self.deadline = 0.0
        self.expiry: asyncio.TimerHandle | None = None
        self.worker = False
        self.challenge = uuid4()
        self.issued = 0.0
        self.last = 0
        self.index = 0
        self.pending: dict[int, asyncio.Future[Result]] = {}
        self.active: dict[int, asyncio.Task[None]] = {}

    def live(self) -> bool:
        return (
            self.ready.is_set() and not self.closed.is_set() and now() < self.deadline
        )

    def stop(self) -> None:
        if self.closed.is_set():
            return
        if self.expiry:
            self.expiry.cancel()
        self.closed.set()
        self.mutual.set()
        self.ready.set()
        for future in self.pending.values():
            if not future.done():
                future.set_result(Result(ok=False))
        for task in self.active.values():
            task.cancel()

    async def disconnected(self, state: ConnectionState) -> None:
        self.stop()

    async def send(
        self, body: Body, index: int = 0, *, peer: UUID | None = None
    ) -> None:
        frame = Packet(
            worker=self.worker,
            lease=self.link.lease,
            source=self.link.host,
            destination=self.link.peer,
            binding=self.binding,
            generation=self.generation,
            peer=peer or self.peer,
            index=index,
            body=body,
        )
        await self.connection.publish(
            relay_subject(self.link.host, self.link.peer),
            encode(frame, MAX_FRAME_BYTES),
        )

    async def call(self, request: Request, timeout: float) -> Result:
        if not self.live() or len(self.pending) >= MAX_CALLS or timeout <= 0:
            raise RemoteUnavailable
        self.index += 1
        index = self.index
        future = self.pending[index] = asyncio.get_running_loop().create_future()
        try:
            async with asyncio.timeout(timeout):
                await self.send(request, index)
                result = await future
                if not self.live() or not result.ok:
                    raise RemoteUnavailable
                return result
        except TimeoutError, BusError, ProtocolError:
            raise RemoteUnavailable from None
        finally:
            del self.pending[index]
            if self.live() and (not future.done() or future.cancelled()):
                with suppress(BusError):
                    await self.send(Cancel(cancel=index))

    async def answer(self, index: int, request: Request) -> None:
        try:
            result = await self.handle(request)
        except Exception as error:  # noqa: BLE001 - never relay host diagnostics
            logger.warning(
                "remote call failed kind=%s error=%s",
                type(request).__name__,
                type(error).__name__,
            )
            result = Result(ok=False)
        if self.live():
            try:
                await self.send(result, index)
            except BusError, ProtocolError:
                self.stop()

    def wake_pump(self, echo: tuple[UUID, UUID] | None) -> None:
        try:
            self.echoes.put_nowait(echo)
        except asyncio.QueueFull:
            self.stop()

    def receive(self, message: Message) -> None:
        if self.closed.is_set() or message.subject != relay_subject(
            self.link.peer, self.link.host
        ):
            return
        try:
            frame = packet(message.payload)
        except ProtocolError:
            return
        if (
            (frame.source, frame.destination, frame.binding)
            != (self.link.peer, self.link.host, self.binding)
            or frame.worker == self.worker
            or frame.lease != self.link.lease
            or frame.peer not in (None, self.generation)
            or self.peer not in (None, frame.generation)
        ):
            return
        if self.ready.is_set() and not self.live():
            self.stop()
            return
        body = frame.body
        if isinstance(body, Challenge):
            if self.peer == frame.generation and frame.peer == self.generation:
                self.mutual.set()
                for call, task in self.active.items():
                    if (
                        call <= frame.index
                        and call not in body.active
                        and not task.cancelling()
                    ):
                        task.cancel()
            self.wake_pump((frame.generation, body.nonce))
            return
        if frame.peer != self.generation:
            return
        if isinstance(body, Echo):
            if (
                body.answer == self.challenge
                and self.issued
                and now() < self.issued + self.link.lease
            ):
                self.peer = frame.generation
                self.deadline = self.issued + self.link.lease
                if self.expiry:
                    self.expiry.cancel()
                self.expiry = asyncio.get_running_loop().call_at(
                    self.deadline, self.stop
                )
                self.issued = 0
                if not self.ready.is_set():
                    # The initial lease may expire before the next scheduled probe.
                    self.ready.set()
                    self.wake_pump(None)
            return
        if not self.live():
            return
        index = frame.index
        if isinstance(body, Goodbye):
            self.stop()
        elif isinstance(body, Cancel):
            if task := self.active.get(body.cancel):
                task.cancel()
        elif isinstance(body, Result):
            if (future := self.pending.get(index)) and not future.done():
                future.set_result(body)
        elif index > self.last:
            self.last = index
            if len(self.active) >= MAX_CALLS:
                self.stop()
                return
            work = self.active[index] = asyncio.create_task(self.answer(index, body))
            work.add_done_callback(lambda _: self.active.pop(index, None))

    async def pump(self) -> None:
        try:
            while not self.closed.is_set():
                if self.ready.is_set() and not self.live():
                    return
                if not self.issued or now() >= self.issued + self.link.lease:
                    self.issued = now()
                    self.challenge = uuid4()
                await self.send(
                    Challenge(nonce=self.challenge, active=tuple(self.pending)),
                    self.index,
                )
                end = now() + self.link.lease / PROBES_PER_LEASE
                if self.ready.is_set():
                    end = min(end, self.deadline)
                with suppress(TimeoutError):
                    async with asyncio.timeout_at(end):
                        while (echo := await self.echoes.get()) is not None:
                            generation, nonce = echo
                            if self.peer in (None, generation):
                                await self.send(Echo(answer=nonce), peer=generation)
        except BusError:
            return
        finally:
            self.stop()

    @asynccontextmanager
    async def open(self, *, worker: bool = False) -> AsyncGenerator[Session]:
        self.worker = worker
        self.echoes: asyncio.Queue[tuple[UUID, UUID] | None] = asyncio.Queue(MAX_CALLS)
        async with (
            self.link.endpoint() as (url, password, tls),
            connect(
                url,
                user=self.link.host,
                password=password,
                tls=tls,
                on_disconnect=self.disconnected,
                reconnect=False,
                bounded_close=True,
                on_core_message=self.receive,
            ) as connection,
        ):
            self.connection = connection
            await connection.subscribe(relay_subject(self.link.peer, self.link.host))
            await connection.flush()
            pump = asyncio.create_task(self.pump())
            try:
                try:
                    async with asyncio.timeout(30):
                        await self.ready.wait()
                        if not worker:
                            await self.mutual.wait()
                except TimeoutError:
                    raise RemoteUnavailable from None
                if not self.live():
                    raise RemoteUnavailable
                yield self
            finally:
                active = list(self.active.values())
                self.stop()
                pump.cancel()
                await asyncio.gather(pump, *active, return_exceptions=True)
                with suppress(BusError, TimeoutError):
                    async with asyncio.timeout(self.link.lease):
                        await self.send(Goodbye())
                        await connection.flush()
