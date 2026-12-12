"""Daemon generation recovery and shutdown share one sidecar lifetime."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

import pytest

from agentmesh.broker.server import HOST, RunningServer
from agentmesh.contract.spawn import SpawnContract
from agentmesh.runtimes.daemon import DaemonError
from agentmesh.sidecar.service import serve_supervised
from agentmesh.sidecar.supervisor import Notice, NoticeKind, StartedRuntime
from tests.toolkit.daemons import daemon_program
from tests.toolkit.messages import a_delivery, a_wait
from tests.toolkit.peers import sidecar_broker
from tests.toolkit.processes import is_running, kill
from tests.toolkit.sidecars import Sidecars, socket_path, wire_peer
from tests.toolkit.supervision import HeldTurns, launch, publish, work

AGENT = SpawnContract("worker")


class TestSupervisedRecovery:
    async def test_pending_wait_claims_head_when_initial_daemon_is_ready(
        self, sidecars: Sidecars
    ) -> None:
        observer = await sidecars.observer(publish=(AGENT.subject,))
        message = work(AGENT.subject, "queued at startup")
        with socket_path() as path:
            async with (
                daemon_program() as daemon,
                observer as broker,
                AsyncExitStack() as stack,
            ):
                runtime = daemon.runtime()
                starting = daemon.task(
                    stack.enter_async_context(
                        sidecars.supervise(AGENT, path, launch(runtime))
                    )
                )
                started = await daemon.observe("started")
                async with wire_peer(path) as bridge:
                    await bridge.start_wait()
                    await publish(broker, message)
                    await daemon.command("ready")
                    await starting
                    assert await bridge.reply() == a_delivery(message=message)
                    await bridge.send(a_wait(timeout=0))
                    assert await bridge.reply() == a_delivery(message=None)
                assert daemon.turns == []
            assert not path.exists()
            assert not is_running(int(started["pid"]))

    @pytest.mark.parametrize(
        "cancel", [False, True], ids=["launch-fails", "cancel-startup"]
    )
    async def test_initial_failure_and_cancellation_release_broker_socket_and_child(
        self, cancel: bool
    ) -> None:
        with socket_path() as path:
            async with daemon_program() as daemon, sidecar_broker() as broker:
                runtime = daemon.runtime()
                async with AsyncExitStack() as stack:
                    starting = daemon.task(
                        stack.enter_async_context(
                            serve_supervised(
                                AGENT,
                                path,
                                f"nats://{HOST}:{broker.port}",
                                launch(runtime),
                            )
                        )
                    )
                    started = await daemon.observe("started")
                    async with wire_peer(path) as bridge:
                        await bridge.start_wait()
                        if cancel:
                            starting.cancel()
                            failure: type[BaseException] = asyncio.CancelledError
                        else:
                            await daemon.command("exit")
                            failure = DaemonError
                        with pytest.raises(failure):
                            await starting
                        assert await bridge.reader.read() == b""
                await broker.closed.wait()
                assert not path.exists()
                assert not is_running(int(started["pid"]))

    async def test_idle_retirement_closes_old_bridge_before_replacement_enters(
        self, sidecars: Sidecars
    ) -> None:
        notices: asyncio.Queue[Notice] = asyncio.Queue()
        path_seen: asyncio.Queue[Path] = asyncio.Queue()
        observer = await sidecars.observer(publish=(AGENT.subject,))
        message = work(AGENT.subject, "for replacement")
        with socket_path() as path:
            async with (
                daemon_program() as initial,
                daemon_program() as replacement,
                observer as broker,
            ):
                first, last = initial.runtime(), replacement.runtime()
                runtimes = iter((first, last))

                @asynccontextmanager
                async def factory(socket: Path) -> AsyncGenerator[StartedRuntime]:
                    runtime = next(runtimes)
                    path_seen.put_nowait(socket)
                    async with runtime:
                        yield StartedRuntime(runtime, context_lost=runtime is last)

                async with AsyncExitStack() as stack:
                    starting = initial.task(
                        stack.enter_async_context(
                            sidecars.supervise(
                                AGENT, path, factory, on_notice=notices.put_nowait
                            )
                        )
                    )
                    started = await initial.observe("started")
                    assert await path_seen.get() == path
                    await initial.command("ready")
                    await starting
                    async with wire_peer(path) as old:
                        await old.start_wait()
                        await initial.command("exit")
                        assert await old.reader.read() == b""

                        restarted = await replacement.observe("started")
                        assert await path_seen.get() == path
                        assert not is_running(int(started["pid"]))
                        await publish(broker, message)
                        await replacement.command("ready")
                        assert await notices.get() == Notice(NoticeKind.CONTEXT_LOST)
                        await replacement.command("read")
                        assert await replacement.observe("turn") == {
                            "id": 1,
                            "count": 1,
                            "pid": restarted["pid"],
                            "payload": message.payload,
                        }
                        await replacement.command("accepted")
                        await replacement.command("done")
                assert not is_running(int(restarted["pid"]))
                assert path_seen.empty()

    @pytest.mark.parametrize(
        "accepted", [False, True], ids=["before-receipt", "after-receipt"]
    )
    async def test_interrupted_claim_is_reported_and_only_unclaimed_tail_is_replaced(
        self, sidecars: Sidecars, accepted: bool
    ) -> None:
        notices: asyncio.Queue[Notice] = asyncio.Queue()
        fallback = HeldTurns()
        first = work(AGENT.subject, "interrupted")
        observer = await sidecars.observer(publish=(AGENT.subject,))
        with socket_path() as path:
            async with (
                daemon_program() as daemon,
                observer as broker,
                AsyncExitStack() as stack,
            ):
                factories = iter((launch(daemon.runtime()), launch(fallback.runtime)))
                starting = daemon.task(
                    stack.enter_async_context(
                        sidecars.supervise(
                            AGENT,
                            path,
                            lambda path: next(factories)(path),
                            on_notice=notices.put_nowait,
                        )
                    )
                )
                started = await daemon.observe("started")
                await daemon.command("ready")
                await starting
                await publish(broker, first)
                await daemon.command("read")
                assert await daemon.observe("turn") == {
                    "id": 1,
                    "count": 1,
                    "pid": started["pid"],
                    "payload": first.payload,
                }
                if accepted:
                    await daemon.queue_reply_before_poll(
                        b'{"type":"accepted","id":1}\n'
                    )
                async with wire_peer(path) as bridge:
                    # A local round trip lets the loop receive the prequeued record.
                    await bridge.send(a_wait(timeout=0))
                    assert await bridge.reply() == a_delivery(message=None)
                    await publish(broker, work(AGENT.subject, "retained"))
                    await daemon.command("exit")
                    assert await bridge.reader.read() == b""
                notice = await notices.get()
                assert notice == Notice(
                    NoticeKind.TURN_INTERRUPTED, first.id, accepted, notice.reason, 17
                )
                assert notice.reason in {"child exited", "control channel closed"}
                assert await fallback.finish(1) == ["retained"]

    @pytest.mark.parametrize(
        "already_closed", [False, True], ids=["startup-exit", "closed-at-promotion"]
    )
    async def test_failed_replacement_pauses_until_one_retry_reserves_the_factory(
        self, sidecars: Sidecars, already_closed: bool
    ) -> None:
        notices: asyncio.Queue[Notice] = asyncio.Queue()
        runner = HeldTurns()
        observer = await sidecars.observer(publish=(AGENT.subject,))
        with socket_path() as path:
            async with (
                daemon_program() as initial,
                daemon_program() as candidate,
                observer as broker,
            ):
                original, failed = initial.runtime(), candidate.runtime()

                @asynccontextmanager
                async def replacement(_: Path) -> AsyncGenerator[StartedRuntime]:
                    async with failed:
                        if already_closed:
                            await failed.wait_closed()
                        yield StartedRuntime(failed)

                factories = iter(
                    (launch(original), replacement, launch(runner.runtime))
                )
                async with AsyncExitStack() as stack:
                    starting = initial.task(
                        stack.enter_async_context(
                            sidecars.supervise(
                                AGENT,
                                path,
                                lambda path: next(factories)(path),
                                on_notice=notices.put_nowait,
                            )
                        )
                    )
                    await initial.observe("started")
                    await initial.command("ready")
                    control = await starting
                    assert not control.retry_runtime()

                    await initial.command("exit")
                    failed_child = await candidate.observe("started")
                    async with wire_peer(path) as waiting:
                        await waiting.start_wait()
                        await publish(broker, work(AGENT.subject, "retained"))
                        if already_closed:
                            await candidate.command("ready")
                        await candidate.command("exit")
                        notice = await notices.get()
                        assert notice == Notice(
                            NoticeKind.REPLACEMENT_FAILED,
                            reason=notice.reason,
                            status=17,
                        )
                        assert notice.reason in {
                            "child exited",
                            "control channel closed",
                        }
                        assert await waiting.reader.read() == b""
                    assert not is_running(int(failed_child["pid"]))
                    async with wire_peer(path) as refused:
                        assert await refused.reader.read() == b""
                    assert control.retry_runtime()
                    assert not control.retry_runtime()
                    assert await runner.finish(1) == ["retained"]
                    assert notices.empty()

    @pytest.mark.parametrize("broker_lost", [False, True], ids=["stop", "broker-loss"])
    async def test_shutdown_reaps_an_accepted_turn_and_starts_no_replacement(
        self, sidecars: Sidecars, nats_server: RunningServer, broker_lost: bool
    ) -> None:
        observer = await sidecars.observer(publish=(AGENT.subject,))
        attempts: asyncio.Queue[Path] = asyncio.Queue()
        message = work(AGENT.subject, "active on stop")
        with socket_path() as path:
            async with (
                daemon_program() as daemon,
                observer as broker,
                AsyncExitStack() as sockets,
            ):
                runtime = daemon.runtime()

                @asynccontextmanager
                async def factory(socket: Path) -> AsyncGenerator[StartedRuntime]:
                    attempts.put_nowait(socket)
                    async with runtime:
                        yield StartedRuntime(runtime)

                async with AsyncExitStack() as service:
                    starting = daemon.task(
                        service.enter_async_context(
                            sidecars.supervise(AGENT, path, factory)
                        )
                    )
                    started = await daemon.observe("started")
                    await daemon.command("ready")
                    control = await starting
                    assert await attempts.get() == path
                    peer = await sockets.enter_async_context(wire_peer(path))
                    await publish(broker, message)
                    await daemon.command("read")
                    assert await daemon.observe("turn") == {
                        "id": 1,
                        "count": 1,
                        "pid": started["pid"],
                        "payload": message.payload,
                    }
                    await daemon.queue_reply_before_poll(
                        b'{"type":"accepted","id":1}\n'
                    )
                    await peer.start_wait()
                    if broker_lost:
                        kill(nats_server.pid)
                        assert await peer.reader.read() == b""

                assert await peer.reader.read() == b""
                assert not path.exists()
                assert not is_running(int(started["pid"]))
                assert attempts.empty()
                assert not control.retry_runtime()

    async def test_stop_cancels_a_replacement_before_readiness(
        self, sidecars: Sidecars
    ) -> None:
        with socket_path() as path:
            async with (
                daemon_program() as initial,
                daemon_program() as candidate,
                AsyncExitStack() as sockets,
            ):
                factories = iter(
                    (launch(initial.runtime()), launch(candidate.runtime()))
                )
                async with AsyncExitStack() as service:
                    starting = initial.task(
                        service.enter_async_context(
                            sidecars.supervise(
                                AGENT, path, lambda path: next(factories)(path)
                            )
                        )
                    )
                    await initial.observe("started")
                    await initial.command("ready")
                    await starting
                    await initial.command("exit")
                    started = await candidate.observe("started")
                    peer = await sockets.enter_async_context(wire_peer(path))
                    await peer.start_wait()

                assert await peer.reader.read() == b""
                assert not path.exists()
                assert not is_running(int(started["pid"]))
