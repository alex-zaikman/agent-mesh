"""Exercise spawn and request scope through the public mesh and real broker."""

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import UUID, uuid7

import pytest
from pydantic import RootModel

from agentmesh.bridge import Refused, SendReceipt, current_delivery
from agentmesh.bridge.client import BridgeClient, connect
from agentmesh.logs.context import ContextFilter, current_correlation_id
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import (
    Agent,
    AgentNameInUse,
    LifecycleError,
    Mesh,
    SpawnContract,
    StartedRuntime,
)
from tests.toolkit.meshes import retirement_probe


async def test_reply_inherits_request_scope_and_peers_survive_stop(
    mesh: Mesh, caplog: pytest.LogCaptureFixture, request: pytest.FixtureRequest
) -> None:
    log = logging.getLogger(__name__)
    caplog.set_level(logging.INFO, logger=log.name)
    trace_filter = ContextFilter()
    caplog.handler.addFilter(trace_filter)
    request.addfinalizer(lambda: caplog.handler.removeFilter(trace_filter))
    replies: asyncio.Queue[SendReceipt] = asyncio.Queue()
    senders: asyncio.Queue[BridgeClient] = asyncio.Queue()
    results: asyncio.Queue[tuple[str, UUID | None]] = asyncio.Queue()
    request_scope: asyncio.Queue[UUID | None] = asyncio.Queue()

    async def accept(answer: RootModel[str]) -> None:
        log.info("Accepted answer")
        results.put_nowait((answer.root, current_correlation_id()))

    @asynccontextmanager
    async def requester(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with (
            connect(path) as bridge,
            InProcessRuntime(RootModel[str], accept) as runtime,
        ):
            senders.put_nowait(bridge)
            yield StartedRuntime(runtime)

    @asynccontextmanager
    async def worker(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with connect(path) as bridge:

            async def handle(job: RootModel[str]) -> None:
                log.info("Handling job")
                request_scope.put_nowait(current_correlation_id())
                replies.put_nowait(
                    await bridge.send_model(
                        "requester",
                        RootModel(job.root.upper()),
                        kind="result",
                        conversation_id=current_delivery().conversation_id,
                        in_reply_to=current_delivery().message_id,
                    )
                )

            async with InProcessRuntime(RootModel[str], handle) as runtime:
                yield StartedRuntime(runtime)

    target = SpawnContract(
        "worker",
        can_talk_to=("requester",),
        listen_to=("work.jobs",),
        queue_group="workers",
    )
    previous = await mesh.spawn(target, worker)
    source = await mesh.spawn(
        SpawnContract("requester", can_talk_to=("work.jobs",)), requester
    )
    await senders.get()

    assert isinstance(
        await mesh.start_task(source, "forbidden", RootModel("hello")), Refused
    )

    supplied = uuid7()
    receipt = await mesh.start_task(
        source, "work.jobs", RootModel("hello"), correlation_id=supplied
    )
    assert receipt.correlation_id == supplied
    assert await request_scope.get() == supplied
    assert await results.get() == ("HELLO", supplied)
    reply = await replies.get()
    assert reply.correlation_id == receipt.correlation_id
    assert reply.message_id != receipt.message_id
    assert [
        (entry.msg, entry.message_id, entry.correlation_id)
        for entry in caplog.records
        if entry.name == log.name
    ] == [
        ("Handling job", str(receipt.message_id), str(supplied)),
        ("Accepted answer", str(reply.message_id), str(supplied)),
    ]

    await previous.stop()
    current = await mesh.spawn(target, worker)
    await previous.stop()
    assert current.launch_id != previous.launch_id
    receipt = await mesh.start_task(source, "work.jobs", RootModel("again"))
    assert receipt.correlation_id != supplied
    assert await request_scope.get() == receipt.correlation_id
    assert await results.get() == ("AGAIN", receipt.correlation_id)


async def test_cancelled_spawn_releases_private_path_and_name(mesh: Mesh) -> None:
    entered: asyncio.Queue[Path] = asyncio.Queue()

    @asynccontextmanager
    async def blocked(path: Path) -> AsyncGenerator[StartedRuntime]:
        entered.put_nowait(path)
        await asyncio.Event().wait()
        async with InProcessRuntime(RootModel[str], accept) as runtime:
            yield StartedRuntime(runtime)

    async def accept(_: RootModel[str]) -> None:
        pass

    @asynccontextmanager
    async def ready(_: Path) -> AsyncGenerator[StartedRuntime]:
        async with InProcessRuntime(RootModel[str], accept) as runtime:
            yield StartedRuntime(runtime)

    contract = SpawnContract("worker")
    starting = asyncio.create_task(mesh.spawn(contract, blocked))
    path = await entered.get()
    assert_retired = retirement_probe(mesh, contract.name)
    try:
        with pytest.raises(AgentNameInUse):
            await mesh.spawn(contract, ready)
    finally:
        starting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await starting
    assert not path.parent.exists()
    await assert_retired()
    agent = await mesh.spawn(contract, ready)
    await agent.stop()


async def test_agents_cannot_join_each_others_teardown(mesh: Mesh) -> None:
    agents: dict[str, Agent] = {}
    barrier = asyncio.Barrier(2)
    refused: asyncio.Queue[str] = asyncio.Queue()

    @asynccontextmanager
    async def factory(_: Path) -> AsyncGenerator[StartedRuntime]:
        async def stop_peer(peer: RootModel[str]) -> None:
            await barrier.wait()
            with pytest.raises(LifecycleError):
                await agents[peer.root].stop()
            refused.put_nowait(peer.root)

        async with InProcessRuntime(RootModel[str], stop_peer) as runtime:
            yield StartedRuntime(runtime)

    async def noop(_: RootModel[str]) -> None:
        pass

    @asynccontextmanager
    async def sender(path: Path) -> AsyncGenerator[StartedRuntime]:
        async with (
            connect(path) as bridge,
            InProcessRuntime(RootModel[str], noop) as runtime,
        ):
            connected.set_result(bridge)
            yield StartedRuntime(runtime)

    connected: asyncio.Future[BridgeClient] = asyncio.get_running_loop().create_future()
    agents["left"] = await mesh.spawn(SpawnContract("left"), factory)
    agents["right"] = await mesh.spawn(SpawnContract("right"), factory)
    owner = await mesh.spawn(
        SpawnContract("owner", can_talk_to=("left", "right")), sender
    )
    await connected
    await mesh.start_task(owner, "left", RootModel("right"))
    await mesh.start_task(owner, "right", RootModel("left"))
    assert {await refused.get(), await refused.get()} == {"left", "right"}
    async with asyncio.TaskGroup() as group:
        group.create_task(agents["left"].stop())
        group.create_task(agents["left"].stop())
        group.create_task(agents["right"].stop())
