"""Carry one probed bridge over the pinned OpenShell duplex RPC."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from grpc.aio import StreamStreamCall
from openshell._proto import openshell_pb2 as pb

from agentmesh.contract.relay import CHUNK_SIZE, Exchanges, Setup, Start, record
from agentmesh.runtimes.sandbox import RelayFailure, SandboxError


class Interactive:
    def __init__(
        self, call: StreamStreamCall[pb.ExecSandboxInput, pb.ExecSandboxEvent]
    ) -> None:
        self.call = call
        self.events: AsyncIterator[pb.ExecSandboxEvent] = aiter(call)
        self.work: Start | None = None
        self.launched = False
        self.exchanges = Exchanges()

    async def write(self, data: bytes) -> None:
        for offset in range(0, len(data), CHUNK_SIZE):
            await self.call.write(
                pb.ExecSandboxInput(stdin=data[offset : offset + CHUNK_SIZE])
            )

    async def prepare(self, request: pb.ExecSandboxRequest, setup: Setup) -> None:
        await self.call.write(pb.ExecSandboxInput(start=request))
        await self.write(record(setup))
        remaining = setup.probe
        async for event in self.events:
            if event.HasField("stderr"):
                continue
            if event.HasField("exit"):
                raise RelayFailure(event.exit.exit_code)
            chunk = event.stdout.data
            if not chunk or not remaining.startswith(chunk):
                raise SandboxError("invalid bridge probe")
            remaining = remaining[len(chunk) :]
            if not remaining:
                return
        raise SandboxError("incomplete bridge probe")

    def can_start(self) -> bool:
        return self.work is None and not self.call.done()

    def start(self, work: Start) -> None:
        if not self.can_start():
            raise SandboxError("relay unavailable")
        self.work = work

    async def send(self, reader: asyncio.StreamReader) -> None:
        while data := await reader.read(CHUNK_SIZE):
            await self.write(data)
            self.exchanges.answered(data)

    async def exchange(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if self.work is None or self.launched:
            raise SandboxError("missing or reused admission")
        self.launched = True
        await self.write(record(self.work))
        pending = self.work.admitted
        status = None
        async with asyncio.TaskGroup() as group:
            sender = group.create_task(self.send(reader))
            async for event in self.events:
                if status is not None:
                    raise SandboxError("event after relay exit")
                match event.WhichOneof("payload"):
                    case "stdout":
                        data = event.stdout.data
                        # Reject bytes already queued before the host's admission.
                        if pending:
                            prefix = data[: len(pending)]
                            if not pending.startswith(prefix):
                                raise SandboxError("pre-admission data")
                            pending = pending[len(prefix) :]
                            data = data[len(prefix) :]
                        if data:
                            self.exchanges.received(data)
                            writer.write(data)
                            await writer.drain()
                    case "stderr":
                        continue
                    case "exit":
                        status = event.exit.exit_code
                    case _:
                        raise SandboxError("invalid relay event")
            sender.cancel()
        # Exhausting the iterator checks final gRPC status, even after exit.
        if status is None or pending:
            raise SandboxError("incomplete relay result")
        if status:
            raise RelayFailure(status)
        if self.exchanges.pending:
            raise SandboxError("unfinished relay exchange")
