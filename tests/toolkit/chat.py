"""Drive a private owner conversation without Slack."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from mcp import Client

from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.contract.approval import APPROVAL_OPTION
from agentmesh.contract.team import WAKE_OPTION, Action, ManagementStatus, SpawnAgent
from agentmesh.contract.trace import DeliveryContext
from agentmesh.logs.context import current_delivery, current_trace_id
from agentmesh.runtimes.lifecycle import Lifecycle
from agentmesh.spawner import (
    Budget,
    HarnessProfile,
    HarnessSpec,
    Kind,
    Manager,
    RuntimeFactory,
    SpawnContract,
    StartedRuntime,
    open_mesh,
)
from agentmesh.steering.chat import (
    Approval,
    Chat,
    Decision,
    Input,
    Output,
    Post,
    Reply,
    Request,
    Update,
    now,
)
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.mcpprocess import shim_parameters
from tests.toolkit.servers import pinned


class LocalChat:
    workspace = "local"

    def __init__(self) -> None:
        self.incoming: asyncio.Queue[Input | None] = asyncio.Queue()
        self.posts: asyncio.Queue[tuple[str, Output, Post]] = asyncio.Queue()
        self.started_at = now()
        self.clock = self.started_at
        self.unreachable: set[str] = set()
        self.confirm = asyncio.Event()
        self.confirm.set()

    def tick(self) -> Decimal:
        self.clock = max(self.clock + Decimal("0.000001"), now())
        return self.clock

    def send(
        self, text: str, thread: str | None = None, actor: str = "owner"
    ) -> Request:
        stamp = self.tick()
        event = (Reply if thread else Request)(
            actor, str(stamp), thread or str(stamp), text, stamp
        )
        self.incoming.put_nowait(event)
        return event

    async def inputs(self) -> AsyncIterator[Input]:
        while (event := await self.incoming.get()) is not None:
            yield event

    async def post(self, thread: str, message: Output) -> Post:
        stamp = self.tick()
        if thread in self.unreachable:
            raise ConnectionError
        post = Post(str(stamp), stamp)
        self.posts.put_nowait((thread, message, post))
        await self.confirm.wait()
        return post


class Participant:
    def __init__(self) -> None:
        self.messages: asyncio.Queue[DeliveryContext] = asyncio.Queue()
        self.turns: asyncio.Queue[str] = asyncio.Queue()
        self.client: BridgeClient
        self.release = asyncio.Event()
        self.failure: Exception | None = None
        self.release.set()

    @asynccontextmanager
    async def start(self, path: Path) -> AsyncGenerator[StartedRuntime]:
        self.path = path

        async def receive(text: str) -> None:
            self.trace_id = current_trace_id()
            self.messages.put_nowait(current_delivery())
            self.turns.put_nowait(text)
            await self.release.wait()
            if self.failure:
                raise self.failure

        async with connect(path) as self.client:
            runtime = Lifecycle(receive)
            await runtime.start()
            try:
                yield StartedRuntime(runtime)
            finally:
                await runtime.stop()

    async def reply(self, parent: DeliveryContext, kind: Kind, text: str) -> None:
        receipt = await self.client.reply(kind, text, parent=parent)
        assert receipt.task_id == parent.task_id and hasattr(receipt, "message_id"), (
            receipt
        )


class Workforce:
    def __init__(self, root: Path, turns: int = 32) -> None:
        self.chat = LocalChat()
        self.host: Manager
        self.turns = turns
        self.configs = Harnesses(root)
        self.manager = Participant()
        self.staff = {
            "manager": self.manager,
            "peer": Participant(),
            "worker": Participant(),
            "other": Participant(),
        }
        self.launches: list[HarnessSpec] = []

    def build(self, spec: HarnessSpec) -> RuntimeFactory:
        self.launches.append(spec)
        return self.staff[spec.contract.name].start

    @asynccontextmanager
    async def configured(
        self, chat: Chat, owner: str, *, local: bool = True
    ) -> AsyncGenerator[Manager]:
        async with open_mesh(pinned(), runtime_builder=self.build) as mesh:
            self.host = Manager(
                mesh,
                chat,
                owner,
                self.configs.config("lead"),
                peers=frozenset({"peer"}),
                workers=frozenset({"worker", "other"}),
                budget=Budget(turns=self.turns),
                profiles={
                    "test": HarnessProfile(
                        harness="codex",
                        configure=self.configs.config,
                        accepts=lambda _: True,
                    )
                },
            )
            if local:
                await self.host.team.spawn(
                    SpawnContract("peer", ["manager"]),
                    display_name="Peer",
                    purpose="Review",
                    config=self.configs.config("peer"),
                    harness="codex",
                )
            yield self.host

    @asynccontextmanager
    async def run(self) -> AsyncGenerator[None]:
        async with (
            self.configured(self.chat, "owner") as host,
            asyncio.TaskGroup() as group,
        ):
            group.create_task(host.run())
            try:
                async with asyncio.timeout(15):
                    yield
            finally:
                self.chat.incoming.put_nowait(None)

    async def post(self, thread: str, message: Output) -> None:
        root, actual, _ = await self.chat.posts.get()
        assert (root, actual) == (thread, message), (root, actual)

    async def start(self) -> tuple[str, DeliveryContext]:
        event = self.chat.send("run")
        parent = await self.manager.messages.get()
        await self.manager.reply(parent, Kind.UPDATE, "working")
        await self.post(event.thread, Update("working"))
        return event.thread, parent


def arguments(wake: DeliveryContext) -> dict[str, str | int]:
    return {
        "conversation_id": str(wake.conversation_id),
        "in_reply_to": str(wake.message_id),
        "delivery_attempt": wake.delivery_attempt,
        "operation_id": str(uuid4()),
    }


async def hire(
    manager: Participant, wake: DeliveryContext, name: str
) -> ManagementStatus:
    async with connect(manager.path) as client:
        result = await client.manage(
            Action.SPAWN,
            SpawnAgent(
                **arguments(wake),
                name=name,
                role="test",
                purpose="test",
                harness="test",
            ),
        )
        return result.result


def shim(participant: Participant) -> Client:
    params = shim_parameters(participant.path)
    params.args.extend([WAKE_OPTION, APPROVAL_OPTION])
    return Client(params)


async def card(chat: LocalChat, approve: bool) -> Decision:
    thread, approval, post = await chat.posts.get()
    assert isinstance(approval, Approval), approval
    return Decision("owner", thread, post.id, approval.token, approve)
