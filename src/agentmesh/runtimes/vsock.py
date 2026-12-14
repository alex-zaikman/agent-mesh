"""Receive bounded guest output and status on the attempt's private stream."""

import asyncio
from uuid import uuid4

from agentmesh.contract.relay import (
    CHUNK_SIZE,
    VM_HEADER,
    Setup,
    header,
    record,
)
from agentmesh.runtimes.relay import RelaySession
from agentmesh.runtimes.sandbox import RelayFailure, SandboxError


class GuestStream(RelaySession):
    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        super().__init__()
        self.reader = reader
        self.writer = writer
        self.ready = False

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

    def _available(self) -> bool:
        return self.ready and not self.writer.is_closing() and not self.reader.at_eof()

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
        work = self._begin()
        self.writer.write(record(work))
        await self.writer.drain()
        if await self.receive() != work.admitted:
            raise SandboxError("missing admission prefix")
        async with asyncio.TaskGroup() as group:
            sender = group.create_task(self.replies(reader))
            while data := await self.receive():
                await self._forward(data, writer)
            sender.cancel()
        if not self.exchanges.complete:
            raise SandboxError("incomplete guest exchange")
