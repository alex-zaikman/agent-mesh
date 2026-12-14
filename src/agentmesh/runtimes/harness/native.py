"""Drive one read-only Codex App Server turn with single-file creation consent."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from pathlib import Path
from uuid import UUID, uuid7

from agentmesh.contract.approval import Proposal, Verdict
from agentmesh.contract.remote import Effect
from agentmesh.contract.trace import DeliveryContext
from agentmesh.runtimes.harness.server import Frame, Server, connect
from agentmesh.runtimes.launch import Child

type Gate = Callable[
    [Proposal, DeliveryContext, Callable[[], bool]], Awaitable[Verdict]
]
type Report = Callable[[UUID, str, UUID | None, Effect | None], Awaitable[None]]

MAX_FILE_BYTES = 256
UNCONFIRMED = "Edit unconfirmed. Check the file before retrying."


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
        self.operations: dict[str, UUID] = {}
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
            and len(json.dumps(change["diff"])) <= MAX_FILE_BYTES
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
            self.operations[item] = proposal.operation_id
            verdict = await self.gate(proposal, self.delivery, current)
            approved = verdict == Verdict.APPROVED and current()
            if approved:
                self.accepted[item] = preview
        await self.server.send(
            id=request["id"], result={"decision": "accept" if approved else "decline"}
        )
        if operation := self.operations.get(item):
            await self.report(self.delivery.task_id, "", operation, None)

    async def completed(self, item: Frame) -> None:
        key = item["id"]
        self.previews.pop(key, None)
        operation = self.operations.pop(key, None)
        if preview := self.accepted.pop(key, None):
            path = Path(preview["path"])
            confirmed = (
                item["status"] == "completed"
                and item["changes"] == [preview]
                and not path.is_symlink()
                and path.is_file()
                and path.stat().st_size <= MAX_FILE_BYTES
                and path.read_bytes() == preview["diff"].encode()
            )
            await self.report(
                self.delivery.task_id,
                f"Confirmed creation of {path.name}." if confirmed else UNCONFIRMED,
                operation,
                Effect.CREATED if confirmed else Effect.UNKNOWN,
            )
        elif item["status"] == "declined":
            await self.report(
                self.delivery.task_id,
                "Codex declined the file change.",
                operation,
                Effect.DECLINED,
            )

    async def handle_item(
        self,
        event: Frame,
        group: asyncio.TaskGroup,
        pending: dict[int | str, asyncio.Task[None]],
    ) -> None:
        params = event["params"]
        item = params.get("item", {})
        match event.get("method"):
            case "item/started" if item.get("type") == "fileChange":
                if item["status"] == "inProgress" and len(item["changes"]) == 1:
                    self.previews[item["id"]] = item["changes"][0]
            case "item/fileChange/patchUpdated":
                self.previews.pop(params["itemId"], None)
            case "item/fileChange/requestApproval":
                key = params["itemId"]
                if key in self.used:
                    raise ValueError("duplicate file request")
                self.used.add(key)
                pending[event["id"]] = group.create_task(self.decide(event, key))
            case "item/completed" if item.get("type") == "fileChange":
                await self.completed(item)
            case "item/commandExecution/requestApproval":
                await self.server.send(id=event["id"], result={"decision": "decline"})
            case _ if "id" in event:
                raise ValueError("unsupported Codex request")

    async def run(self, thread: str, turn: str) -> None:
        pending: dict[int | str, asyncio.Task[None]] = {}
        try:
            async with asyncio.TaskGroup() as group:
                while True:
                    event = await self.server.read()
                    params = event.get("params", {})
                    match event.get("method"):
                        case "serverRequest/resolved":
                            if waiting := pending.pop(params["requestId"], None):
                                waiting.cancel()
                        case _ if params.get("threadId") != thread:
                            if "id" in event:
                                raise ValueError("unrelated server request")
                        case "turn/completed" if params["turn"]["id"] == turn:
                            for waiting in pending.values():
                                waiting.cancel()
                            if params["turn"]["status"] != "completed":
                                raise ValueError("Codex turn failed")
                            return
                        case _ if params.get("turnId") != turn:
                            if "id" in event:
                                raise ValueError("wrong turn")
                        case _:
                            await self.handle_item(event, group, pending)
        finally:
            for item in self.accepted:
                await self.report(
                    self.delivery.task_id,
                    UNCONFIRMED,
                    self.operations.get(item),
                    Effect.UNKNOWN,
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
    async with connect(child) as server:
        thread = await server.start_thread(workspace, previous)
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
