"""Receive bounded guest output and status on the attempt's private stream."""

import asyncio
from uuid import uuid4

from agentmesh.contract.relay import (
    CHUNK_SIZE,
    VM_HEADER,
    Exchanges,
    Setup,
    Start,
    header,
    record,
)
from agentmesh.runtimes.sandbox import RelayFailure, SandboxError


class GuestStream:
    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.ready = False
        self.work: Start | None = None
        self.started = False
        self.exchanges = Exchanges()

    async def receive(self) -> bytes:
        try:
            done, value = header(await self.reader.readexactly(VM_HEADER.size))
            if not done:
                return await self.reader.readexactly(value)
            if value:
                raise RelayFailure(value)
            if await self.reader.read(1):
                raise SandboxError("trailing guest data")
            return b""
        except (ValueError, asyncio.IncompleteReadError) as error:
            raise SandboxError("invalid guest stream") from error

    async def prepare(self, argv: tuple[str, ...]) -> None:
        setup = Setup(challenge=uuid4(), argv=argv)
        self.writer.write(record(setup))
        await self.writer.drain()
        if await self.receive() != setup.probe:
            raise SandboxError("guest probe failed")
        self.ready = True

    def can_start(self) -> bool:
        return (
            self.ready
            and self.work is None
            and not self.writer.is_closing()
            and not self.reader.at_eof()
        )

    def start(self, work: Start) -> None:
        if not self.can_start():
            raise SandboxError("guest unavailable")
        self.work = work

    async def replies(self, reader: asyncio.StreamReader) -> None:
        while data := await reader.read(CHUNK_SIZE):
            self.writer.write(data)
            self.exchanges.answered(data)
            if self.exchanges.pending < 0:
                raise SandboxError("unexpected reply")
            await self.writer.drain()

    async def exchange(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if self.work is None or self.started:
            raise SandboxError("missing or reused admission")
        self.started = True
        self.writer.write(record(self.work))
        await self.writer.drain()
        if await self.receive() != self.work.admitted:
            raise SandboxError("missing admission prefix")
        async with asyncio.TaskGroup() as group:
            sender = group.create_task(self.replies(reader))
            while data := await self.receive():
                self.exchanges.received(data)
                writer.write(data)
                await writer.drain()
            sender.cancel()
        if not self.exchanges.complete:
            raise SandboxError("incomplete guest exchange")
