"""Drive one read-only Codex App Server turn with single-file creation consent."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from uuid import UUID, uuid7

from agentmesh.contract.approval import Proposal, Verdict
from agentmesh.contract.protocol import MAX_FRAME_BYTES
from agentmesh.contract.trace import DeliveryContext
from agentmesh.proc.child import drain
from agentmesh.runtimes.launch import Child
from agentmesh.runtimes.lifecycle import join_shutdown

type Gate = Callable[
    [Proposal, DeliveryContext, Callable[[], bool]], Awaitable[Verdict]
]
type Report = Callable[[UUID, str], Awaitable[None]]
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


class FileTurn:
    """Accept only a new plain text file directly in the private workspace."""

    def __init__(
        self,
        server: Server,
        workspace: Path,
        delivery: DeliveryContext,
        gate: Gate,
        report: Report,
    ) -> None:
        self.server = server
        self.workspace = workspace.resolve()
        self.delivery = delivery
        self.gate = gate
        self.report = report
        self.previews: dict[str, Frame] = {}
        self.accepted: dict[str, Frame] = {}
        self.used: set[str] = set()

    def eligible(self, change: Frame) -> bool:
        path = Path(change["path"])
        return (
            change.get("kind") == {"type": "add"}
            and path.is_absolute()
            and path.parent.resolve() == self.workspace
            and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}\.txt", path.name) is not None
            and not path.exists(follow_symlinks=False)
            and isinstance(change.get("diff"), str)
            and len(json.dumps(change["diff"])) <= 256
        )

    async def decide(self, request: Frame, item: str) -> None:
        preview = self.previews.get(item)

        def current() -> bool:
            return bool(
                preview
                and self.previews.get(item) is preview
                and self.eligible(preview)
            )

        approved = False
        if preview and current() and request["params"].get("grantRoot") is None:
            proposal = Proposal(
                operation_id=uuid7(),
                conversation_id=self.delivery.conversation_id,
                in_reply_to=self.delivery.message_id,
                delivery_attempt=self.delivery.delivery_attempt,
                action="Create file with exact JSON string content",
                target=Path(preview["path"]).name,
                reason=json.dumps(preview["diff"]),
            )
            verdict = await self.gate(proposal, self.delivery, current)
            approved = verdict == Verdict.APPROVED and current()
            if approved:
                self.accepted[item] = preview
        await self.server.send(
            id=request["id"], result={"decision": "accept" if approved else "decline"}
        )

    async def completed(self, item: Frame) -> None:
        key = item["id"]
        self.previews.pop(key, None)
        if preview := self.accepted.pop(key, None):
            path = Path(preview["path"])
            confirmed = (
                item["status"] == "completed"
                and item["changes"] == [preview]
                and not path.is_symlink()
                and path.is_file()
                and path.stat().st_size <= 256
                and path.read_bytes() == preview["diff"].encode()
            )
            await self.report(
                self.delivery.task_id,
                f"Confirmed creation of {path.name}."
                if confirmed
                else "Edit unconfirmed. Check the file before retrying.",
            )
        elif item["status"] == "declined":
            await self.report(self.delivery.task_id, "Codex declined the file change.")

    async def run(self, thread: str, turn: str) -> None:
        pending: dict[int | str, asyncio.Task[None]] = {}
        try:
            async with asyncio.TaskGroup() as group:
                while True:
                    event = await self.server.read()
                    params = event.get("params", {})
                    method = event.get("method")
                    if method == "serverRequest/resolved":
                        if waiting := pending.pop(params["requestId"], None):
                            waiting.cancel()
                        continue
                    if params.get("threadId") != thread:
                        if "id" in event:
                            raise ValueError("unrelated server request")
                        continue
                    if method == "turn/completed" and params["turn"]["id"] == turn:
                        for waiting in pending.values():
                            waiting.cancel()
                        if params["turn"]["status"] != "completed":
                            raise ValueError("Codex turn failed")
                        break
                    if params.get("turnId") != turn:
                        if "id" in event:
                            raise ValueError("wrong turn")
                        continue
                    item = params.get("item", {})
                    match method:
                        case "item/started" if item.get("type") == "fileChange":
                            if (
                                item["status"] == "inProgress"
                                and len(item["changes"]) == 1
                            ):
                                self.previews[item["id"]] = item["changes"][0]
                        case "item/fileChange/patchUpdated":
                            self.previews.pop(params["itemId"], None)
                        case "item/fileChange/requestApproval":
                            key = params["itemId"]
                            if key in self.used:
                                raise ValueError("duplicate file request")
                            self.used.add(key)
                            pending[event["id"]] = group.create_task(
                                self.decide(event, key)
                            )
                        case "item/completed" if item.get("type") == "fileChange":
                            await self.completed(item)
                        case "item/commandExecution/requestApproval":
                            await self.server.send(
                                id=event["id"], result={"decision": "decline"}
                            )
                        case _ if "id" in event:
                            raise ValueError("unsupported Codex request")
        finally:
            if self.accepted:
                await self.report(
                    self.delivery.task_id,
                    "Edit unconfirmed. Check the file before retrying.",
                )


async def app_server(
    child: Child,
    workspace: Path,
    data: bytes,
    previous: str | None,
    delivery: DeliveryContext,
    gate: Gate,
    report: Report,
) -> str:
    process = await child.spawn(
        asyncio.subprocess.PIPE, asyncio.subprocess.PIPE, one_shot=True
    )
    assert process.stdout and process.stdin
    server = Server(process.stdout, process.stdin)
    try:
        await server.call(
            1, "initialize", clientInfo={"name": "agentmesh", "version": "1"}
        )
        await server.send(method="initialized")
        result = await server.call(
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
        response = await server.call(
            3,
            "turn/start",
            threadId=thread,
            input=[{"type": "text", "text": data.decode()}],
        )
        await FileTurn(server, workspace, delivery, gate, report).run(
            thread, response["turn"]["id"]
        )
        return thread
    finally:

        async def cleanup() -> None:
            await asyncio.gather(drain(server.reader), child.stop(process))

        await join_shutdown(asyncio.create_task(cleanup()))
