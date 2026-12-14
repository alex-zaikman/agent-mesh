"""Own the Codex App Server process, JSON frames and read-only thread handshake."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.proc.child import drain
from agentmesh.runtimes.launch import Child
from agentmesh.runtimes.lifecycle import join_shutdown

type Frame = dict[str, Any]


class Server:
    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.reader = reader
        self.writer = writer

    async def send(self, **frame: Any) -> None:
        self.writer.write(json.dumps(frame).encode() + b"\n")
        await self.writer.drain()

    async def read(self) -> Frame:
        frame = bytearray()
        while len(frame) < MAX_FRAME_BYTES:
            try:
                frame.extend(await self.reader.readuntil())
            except asyncio.LimitOverrunError as error:
                frame.extend(await self.reader.readexactly(error.consumed))
                continue
            if len(frame) <= MAX_FRAME_BYTES:
                return json.loads(frame)
        raise ValueError("Codex event exceeds the frame limit")

    async def call(self, identifier: int, method: str, **params: Any) -> Frame:
        await self.send(id=identifier, method=method, params=params)
        while True:
            event = await self.read()
            if "method" in event and "id" in event:
                raise ValueError("unexpected approval during startup")
            if event.get("id") == identifier:
                return event["result"]

    async def start_thread(self, workspace: Path, previous: str | None) -> str:
        await self.call(
            1, "initialize", clientInfo={"name": "agentmesh", "version": "1"}
        )
        await self.send(method="initialized")
        result = await self.call(
            2,
            "thread/resume" if previous else "thread/start",
            cwd=str(workspace),
            sandbox="read-only",
            approvalPolicy="on-request",
            **({"threadId": previous} if previous else {}),
        )
        if (
            result.get("approvalPolicy") != "on-request"
            or result.get("approvalsReviewer") != "user"
            or result.get("sandbox") != {"type": "readOnly", "networkAccess": False}
        ):
            raise ValueError("Codex did not confirm the requested policy")
        thread = result["thread"]["id"]
        if previous and previous != thread:
            raise ValueError("different Codex thread")
        return thread


@asynccontextmanager
async def connect(child: Child) -> AsyncGenerator[Server]:
    process = await child.spawn(
        asyncio.subprocess.PIPE, asyncio.subprocess.PIPE, one_shot=True
    )
    assert process.stdout and process.stdin
    server = Server(process.stdout, process.stdin)
    try:
        yield server
    finally:

        async def cleanup() -> None:
            await asyncio.gather(drain(server.reader), child.stop(process))

        await join_shutdown(asyncio.create_task(cleanup()))
