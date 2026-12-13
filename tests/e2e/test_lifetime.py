"""Sidecar startup and teardown release the Unix and broker resources."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
from contextlib import AsyncExitStack, suppress
from pathlib import Path
from uuid import uuid7

import pytest

from agentmesh.bridge import Kind
from agentmesh.bridge.client import connect
from agentmesh.bridge.errors import BridgeClosed, SendUnconfirmed
from agentmesh.broker.server import HOST, RunningServer
from agentmesh.bus.errors import ConnectionFailed
from agentmesh.contract.envelope import (
    MAX_ENVELOPE_BYTES,
    decode_envelope,
)
from agentmesh.contract.errors import ContractError
from agentmesh.contract.protocol import MAX_FRAME_BYTES, encode_frame
from agentmesh.contract.spawn import SpawnContract
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.service import serve
from agentmesh.sidecar.tasks import Tasks
from tests.toolkit.messages import (
    a_delivery,
    a_send,
    a_wait,
    an_envelope,
    sized,
)
from tests.toolkit.peers import sidecar_broker
from tests.toolkit.sidecars import (
    Sidecars,
    admitted_request,
    large_delivery,
    socket_path,
    wire_peer,
)

AGENT = SpawnContract("worker", can_talk_to=("other",))
DROP_LOG = "Sidecar broker connection closed"


class TestLifetime:
    async def test_durable_contract_is_refused_before_opening_resources(
        self, owner: Tasks
    ) -> None:
        with socket_path() as path:
            with pytest.raises(ContractError, match="non-durable"):
                async with serve(
                    SpawnContract("worker", durable=True), path, "", tasks=owner
                ):
                    pytest.fail("the Core listener started for a durable contract")
            assert not path.exists()

    async def test_unavailable_broker_leaves_no_socket(
        self, owner: Tasks, free_port: int
    ) -> None:
        with socket_path() as path:
            with pytest.raises(ConnectionFailed):
                async with serve(
                    AGENT, path, f"nats://{HOST}:{free_port}", tasks=owner
                ):
                    pytest.fail("the sidecar started without a broker")
            assert not path.exists()

    async def test_socket_bind_failure_releases_the_broker(self, owner: Tasks) -> None:
        with socket_path() as path:
            occupied = path / "missing.sock"
            async with sidecar_broker() as broker:
                with pytest.raises(FileNotFoundError):
                    async with serve(
                        AGENT, occupied, f"nats://{HOST}:{broker.port}", tasks=owner
                    ):
                        pytest.fail("the sidecar started with an invalid socket path")
                await broker.closed.wait()
                assert not occupied.exists()

    async def test_cancel_startup_before_the_subscription_round_trip(
        self, owner: Tasks
    ) -> None:
        async def start(path: Path, url: str) -> None:
            async with serve(AGENT, path, url, tasks=owner):
                pytest.fail("the socket opened before subscriptions were confirmed")

        with socket_path() as path:
            async with (
                sidecar_broker(hold_subscriptions=True) as broker,
                asyncio.TaskGroup() as group,
            ):
                starting = group.create_task(
                    start(path, f"nats://{HOST}:{broker.port}")
                )
                await broker.ready.wait()
                assert not path.exists()
                starting.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await starting
                await broker.closed.wait()
                assert not path.exists()

    async def test_stop_closes_every_socket_and_removes_its_path(
        self, sidecars: Sidecars, caplog: pytest.LogCaptureFixture
    ) -> None:
        observer = await sidecars.observer(publish=(AGENT.subject,))
        large = large_delivery(AGENT.subject)
        async with AsyncExitStack() as sockets, observer as broker:
            async with sidecars.serve(AGENT) as path:
                first = await sockets.enter_async_context(wire_peer(path))
                second = await sockets.enter_async_context(wire_peer(path))
                pause = sockets.enter_context(first.pause_reads())
                await first.send(a_wait())
                await sidecars.publish(large)
                await broker.flush()
                await pause.wait()
                await second.send(a_wait(timeout=0))
                assert await second.reply() == a_delivery(message=None)
                await second.start_wait()

            assert not path.exists()
            assert await second.reader.read() == b""

        assert (logging.WARNING, DROP_LOG) not in [
            (record.levelno, record.getMessage()) for record in caplog.records
        ]

    async def test_real_broker_loss_releases_a_pending_wait_and_removes_the_socket(
        self,
        sidecars: Sidecars,
        nats_server: RunningServer,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        async with (
            sidecars.serve(AGENT) as path,
            wire_peer(path) as pending,
        ):
            await pending.start_wait()
            os.kill(nats_server.pid, signal.SIGKILL)
            assert await pending.reader.read() == b""
            assert not path.exists()

        assert [
            (record.levelno, record.getMessage())
            for record in caplog.records
            if record.name == "agentmesh.sidecar.service"
        ] == [(logging.WARNING, DROP_LOG)]

    async def test_a_publish_followed_by_a_lost_flush_is_unconfirmed(
        self, owner: Tasks
    ) -> None:
        with socket_path() as path:
            async with (
                sidecar_broker() as broker,
                serve(AGENT, path, f"nats://{HOST}:{broker.port}", tasks=owner),
                connect(path) as bridge,
                asyncio.TaskGroup() as tasks,
            ):
                parent = await admitted_request(owner, AGENT)
                operation = uuid7()

                async def send() -> SendUnconfirmed:
                    with pytest.raises(SendUnconfirmed) as error:
                        await bridge.reply(
                            Kind.RESULT,
                            "lost confirmation",
                            parent=parent,
                            operation_id=operation,
                        )
                    return error.value

                sending = tasks.create_task(send())
                published = decode_envelope(await broker.published)
                assert published == an_envelope(
                    id=published.id,
                    correlation_id=published.correlation_id,
                    sender="worker",
                    target="agent.other",
                    payload="lost confirmation",
                    kind="result",
                    operation_id=operation,
                    conversation_id=parent.conversation_id,
                    in_reply_to=parent.id,
                    task_id=published.task_id,
                    hops=1,
                    done=True,
                )
                broker.drop.set()
                assert isinstance((await sending).reason, BridgeClosed)
                assert (await sending).correlation_id == published.correlation_id
                assert not path.exists()

    async def test_backpressured_broker_reset_releases_other_sockets(
        self, owner: Tasks, caplog: pytest.LogCaptureFixture
    ) -> None:
        payload = "x" * (MAX_ENVELOPE_BYTES - 1024)
        with socket_path() as path:
            async with (
                sidecar_broker(stop_at_publish=True) as broker,
                serve(AGENT, path, f"nats://{HOST}:{broker.port}", tasks=owner),
                wire_peer(path) as pending,
                AsyncExitStack() as senders,
            ):
                await pending.start_wait()

                # Exceed the loopback TCP send window while the peer holds reads.
                for _ in range(16):
                    unix = await senders.enter_async_context(wire_peer(path))
                    await unix.send(
                        a_send(
                            payload=payload,
                            parent=await admitted_request(owner, AGENT),
                        ),
                        a_wait(id=2, timeout=0),
                    )
                    assert await unix.reply() == a_delivery(id=2, message=None)
                assert (await broker.published).startswith(b"PUB agent.other ")

                broker.drop.set()
                assert await pending.reader.read() == b""
                assert not path.exists()

        assert sum(record.getMessage() == DROP_LOG for record in caplog.records) == 1

    @pytest.mark.parametrize("queue_frames", [1, 2])
    async def test_pending_send_queue_saturation_retires_only_that_socket(
        self, owner: Tasks, queue_frames: int
    ) -> None:
        settings = SidecarSettings(socket_queue_bytes=queue_frames * MAX_FRAME_BYTES)
        with socket_path() as path:
            async with (
                sidecar_broker() as broker,
                serve(
                    AGENT,
                    path,
                    f"nats://{HOST}:{broker.port}",
                    settings=settings,
                    tasks=owner,
                ),
                wire_peer(path) as blocked,
                wire_peer(path) as healthy,
            ):
                await blocked.send(a_send(parent=await admitted_request(owner, AGENT)))
                await broker.published
                frame = sized(MAX_FRAME_BYTES, a_send, encode_frame)
                queued = [
                    frame.model_copy(update={"id": index + 2})
                    for index in range(queue_frames)
                ]
                await blocked.send(*queued, a_wait(id=5, timeout=0))
                assert await blocked.reply() == a_delivery(id=5, message=None)

                await blocked.send(a_send(id=6))
                with suppress(ConnectionResetError):
                    assert await blocked.reader.read() == b""

                await healthy.send(a_wait(timeout=0))
                assert await healthy.reply() == a_delivery(message=None)
