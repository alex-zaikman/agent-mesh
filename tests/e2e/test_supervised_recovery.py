"""Daemon generation recovery and shutdown share one sidecar lifetime."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from pathlib import Path

import pytest

from agentmesh.broker.server import HOST, RunningServer
from agentmesh.contract.spawn import SpawnContract
from agentmesh.runtimes.daemon import DaemonError
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.sidecar.generation import StartedRuntime
from agentmesh.sidecar.notices import Notice, NoticeKind
from agentmesh.sidecar.service import serve_supervised
from tests.toolkit.daemons import WAKE_TIMEOUT, daemon_program
from tests.toolkit.messages import a_delivery, a_wait
from tests.toolkit.peers import sidecar_broker
from tests.toolkit.processes import guard_process_test, is_running, kill
from tests.toolkit.sidecars import Sidecars, socket_path, wire_peer
from tests.toolkit.supervision import HeldTurns, launch, work
from tests.toolkit.tasks import CompletionGate

AGENT = SpawnContract("worker")


class TestSupervisedRecovery:
    @guard_process_test
    async def test_pending_wait_claims_head_when_initial_daemon_is_ready(
        self, sidecars: Sidecars
    ) -> None:
        capacity = SidecarSettings().inbox_capacity
        observer = await sidecars.observer(publish=(AGENT.subject,))
        message = work(AGENT.subject, "queued at startup")
        queued = work(AGENT.subject, "arrived after the head")
        refused = work(AGENT.subject, "refused before readiness")
        notices: asyncio.Queue[Notice] = asyncio.Queue()
        with socket_path() as path:
            async with (
                daemon_program() as daemon,
                observer,
                AsyncExitStack() as stack,
            ):
                runtime = daemon.runtime()
                starting = daemon.task(
                    stack.enter_async_context(
                        sidecars.supervise(
                            AGENT, path, launch(runtime), on_notice=notices.put_nowait
                        )
                    )
                )
                started = await daemon.observe("started")
                async with wire_peer(path) as bridge:
                    await bridge.start_wait()
                    await sidecars.publish(
                        message,
                        queued,
                        *(replace(queued) for _ in range(capacity - 2)),
                        refused,
                    )
                    assert await notices.get() == Notice(
                        NoticeKind.OVERFLOW, refused.id, task_id=refused.receipt.task_id
                    )
                    await daemon.command("ready")
                    await starting
                    assert await bridge.reply() == a_delivery(
                        message=message.expected()
                    )
                    await daemon.command("read")
                    assert await daemon.observe("turn") == {
                        "id": 1,
                        "count": 1,
                        "pid": started["pid"],
                        "payload": queued.payload,
                        "correlation_id": str(queued.correlation_id),
                        "delivery": queued.context(),
                    }
            assert not path.exists()
            assert not is_running(int(started["pid"]))

    @pytest.mark.parametrize(
        "cancel", [False, True], ids=["launch-fails", "cancel-startup"]
    )
    @guard_process_test
    async def test_initial_failure_and_cancellation_release_broker_socket_and_child(
        self, cancel: bool, owner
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
                                tasks=owner,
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

    @guard_process_test
    async def test_idle_retirement_closes_old_bridge_before_replacement_enters(
        self, sidecars: Sidecars
    ) -> None:
        notices: asyncio.Queue[Notice] = asyncio.Queue()
        replacement_entry: asyncio.Queue[tuple[Path, bool]] = asyncio.Queue()
        observer = await sidecars.observer(publish=(AGENT.subject,))
        message = work(AGENT.subject, "for replacement")
        with socket_path() as path:
            async with (
                daemon_program() as initial,
                daemon_program() as replacement,
                observer,
            ):
                first, last = initial.runtime(), replacement.runtime()

                @asynccontextmanager
                async def replace(socket: Path) -> AsyncGenerator[StartedRuntime]:
                    replacement_entry.put_nowait((socket, old.has_eof()))
                    async with last:
                        yield StartedRuntime(last, context_lost=True)

                factories = iter((launch(first), replace))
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
                    started = await initial.observe("started")
                    await initial.command("ready")
                    await starting
                    async with wire_peer(path) as old:
                        await old.start_wait()
                        await initial.command("exit")
                        assert await replacement_entry.get() == (path, True)

                        restarted = await replacement.observe("started")
                        assert not is_running(int(started["pid"]))
                        await sidecars.publish(message)
                        await replacement.command("ready")
                        assert await notices.get() == Notice(NoticeKind.CONTEXT_LOST)
                        await replacement.command("read")
                        assert await replacement.observe("turn") == {
                            "id": 1,
                            "count": 1,
                            "pid": restarted["pid"],
                            "payload": message.payload,
                            "correlation_id": str(message.correlation_id),
                            "delivery": message.context(),
                        }
                        await replacement.command("accepted")
                        await replacement.command("done")
                assert not is_running(int(restarted["pid"]))
                assert replacement_entry.empty()

    @pytest.mark.parametrize(
        "accepted", [False, True], ids=["before-receipt", "after-receipt"]
    )
    @guard_process_test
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
                observer,
                AsyncExitStack() as stack,
            ):
                runtime = daemon.observed_runtime()
                factories = iter((launch(runtime), launch(fallback.runtime)))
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
                await sidecars.publish(first)
                receipt = await runtime.receipts.get()
                await daemon.command("read")
                assert await daemon.observe("turn") == {
                    "id": 1,
                    "count": 1,
                    "pid": started["pid"],
                    "payload": first.payload,
                    "correlation_id": str(first.correlation_id),
                    "delivery": first.context(),
                }
                if accepted:
                    await daemon.command("accepted")
                    await receipt.wait()
                async with wire_peer(path) as bridge:
                    await bridge.send(a_wait(timeout=0))
                    assert await bridge.reply() == a_delivery(message=None)
                    await sidecars.publish(work(AGENT.subject, "retained"))
                    await daemon.command("exit")
                    assert await bridge.reader.read() == b""
                notice = await notices.get()
                assert notice == Notice(
                    NoticeKind.TURN_INTERRUPTED,
                    first.id,
                    accepted,
                    notice.reason,
                    17,
                    task_id=first.receipt.task_id,
                )
                assert notice.reason in {"child exited", "control channel closed"}
                assert await fallback.finish(1) == ["retained"]

    @pytest.mark.parametrize(
        "already_closed", [False, True], ids=["startup-exit", "closed-at-promotion"]
    )
    @guard_process_test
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
                observer,
            ):
                original, failed = initial.runtime(), candidate.runtime()
                candidate_ready = asyncio.Event()

                @asynccontextmanager
                async def replacement(_: Path) -> AsyncGenerator[StartedRuntime]:
                    async with failed:
                        if already_closed:
                            candidate_ready.set()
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
                        await sidecars.publish(work(AGENT.subject, "retained"))
                        if already_closed:
                            await candidate.command("ready")
                            await candidate_ready.wait()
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
                    assert await notices.get() == Notice(NoticeKind.REPLACEMENT_READY)
                    assert notices.empty()

    @pytest.mark.parametrize("broker_lost", [False, True], ids=["stop", "broker-loss"])
    @guard_process_test
    async def test_shutdown_reaps_an_accepted_turn_and_starts_no_replacement(
        self, sidecars: Sidecars, nats_server: RunningServer, broker_lost: bool
    ) -> None:
        observer = await sidecars.observer(publish=(AGENT.subject,))
        attempts: asyncio.Queue[Path] = asyncio.Queue()
        message = work(AGENT.subject, "active on stop")
        with socket_path() as path:
            async with (
                daemon_program() as daemon,
                observer,
                AsyncExitStack() as sockets,
            ):
                runtime = daemon.observed_runtime()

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
                    await sidecars.publish(message)
                    receipt = await runtime.receipts.get()
                    await daemon.command("read")
                    assert await daemon.observe("turn") == {
                        "id": 1,
                        "count": 1,
                        "pid": started["pid"],
                        "payload": message.payload,
                        "correlation_id": str(message.correlation_id),
                        "delivery": message.context(),
                    }
                    await daemon.command("accepted")
                    await receipt.wait()
                    await peer.start_wait()
                    if broker_lost:
                        kill(nats_server.pid)
                        assert await peer.reader.read() == b""

                assert await peer.reader.read() == b""
                assert not path.exists()
                assert not is_running(int(started["pid"]))
                assert attempts.empty()
                assert not control.retry_runtime()

    @guard_process_test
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

    @guard_process_test
    async def test_parsed_completion_wins_when_daemon_exits_before_wake_returns(
        self, sidecars: Sidecars
    ) -> None:
        capacity = SidecarSettings().inbox_capacity
        first = work(AGENT.subject, "first completion")
        second = work(AGENT.subject, "second completion")
        tail = work(AGENT.subject, "unclaimed")
        refused = work(AGENT.subject, "overflow")
        runner = HeldTurns()
        gate = CompletionGate()
        notices: asyncio.Queue[Notice] = asyncio.Queue()
        observer = await sidecars.observer(publish=(AGENT.subject,))
        with socket_path() as path:
            async with (
                daemon_program() as daemon,
                observer,
                AsyncExitStack() as stack,
            ):
                runtime = daemon.observed_runtime()
                factories = iter(
                    (launch(runtime), launch(runner.runtime, context_lost=True))
                )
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
                await sidecars.publish(first)
                receipt = await runtime.receipts.get()
                await daemon.command("read")
                assert await daemon.observe("turn") == {
                    "id": 1,
                    "count": 1,
                    "pid": started["pid"],
                    "payload": first.payload,
                    "correlation_id": str(first.correlation_id),
                    "delivery": first.context(),
                }
                try:
                    await daemon.command("accepted")
                    await receipt.wait()
                    await sidecars.publish(second, *([tail] * (capacity - 1)), refused)
                    assert await notices.get() == Notice(
                        NoticeKind.OVERFLOW, refused.id, task_id=refused.receipt.task_id
                    )
                    assert runtime.receipts.empty()

                    runtime.completion = gate
                    await daemon.command("done")
                    receipt = await runtime.receipts.get()
                    await daemon.command("read")
                    assert await daemon.observe("turn") == {
                        "id": 2,
                        "count": 2,
                        "pid": started["pid"],
                        "payload": second.payload,
                        "correlation_id": str(second.correlation_id),
                        "delivery": second.context(),
                    }
                    await daemon.command("accepted")
                    await receipt.wait()
                    await daemon.command("done")
                    await gate.completed.wait()
                    await daemon.command("exit")
                    closure = await runtime.wait_closed()
                    assert (closure.status, closure.interrupted) == (17, False)
                finally:
                    gate.release()

                assert await notices.get() == Notice(NoticeKind.CONTEXT_LOST)
                assert await runner.finish(1) == ["unclaimed"]

    @guard_process_test
    async def test_prewrite_rejection_holds_tail_until_daemon_is_reaped(
        self, sidecars: Sidecars
    ) -> None:
        first = work(AGENT.subject, "rejected before write")
        tail = work(AGENT.subject, "unclaimed")
        runner = HeldTurns()
        release = asyncio.Event()
        notices: asyncio.Queue[Notice] = asyncio.Queue()
        observer = await sidecars.observer(publish=(AGENT.subject,))
        with socket_path() as path:
            async with (
                daemon_program() as daemon,
                observer,
                AsyncExitStack() as stack,
            ):
                runtime = daemon.observed_runtime(
                    before_wake=release, stop_timeout=WAKE_TIMEOUT
                )
                factories = iter(
                    (launch(runtime), launch(runner.runtime, context_lost=True))
                )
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
                pid = int(started["pid"])
                await daemon.command("ready")
                await starting
                await daemon.command("park on stop")
                await daemon.observe("armed")
                await sidecars.publish(first, tail)
                await runtime.receipts.get()
                try:
                    await daemon.command("close replies")
                    await daemon.observe("stopping")
                    release.set()
                    assert await notices.get() == Notice(
                        NoticeKind.TURN_FAILED,
                        first.id,
                        False,
                        "LifecycleError",
                        task_id=first.receipt.task_id,
                    )
                    assert is_running(pid)
                    assert notices.empty()
                finally:
                    release.set()
                    kill(pid)

                assert await notices.get() == Notice(NoticeKind.CONTEXT_LOST)
                assert await runner.finish(1) == ["unclaimed"]
                assert daemon.turns == []
                assert not is_running(pid)

    @guard_process_test
    async def test_cancelling_service_exit_still_joins_factory_cleanup(
        self, sidecars: Sidecars
    ) -> None:
        exiting = asyncio.Event()
        release = asyncio.Event()
        cleaned = asyncio.Event()
        runner = HeldTurns()

        @asynccontextmanager
        async def factory(path: Path) -> AsyncGenerator[StartedRuntime]:
            try:
                async with launch(runner.runtime)(path) as generation:
                    yield generation
            finally:
                exiting.set()
                await release.wait()
                cleaned.set()

        async def run(path: Path) -> None:
            async with sidecars.supervise(AGENT, path, factory):
                assert path.exists()

        with socket_path() as path:
            async with asyncio.TaskGroup() as group:
                service = group.create_task(run(path))
                try:
                    await exiting.wait()
                    service.cancel()
                finally:
                    asyncio.get_running_loop().call_soon(release.set)
                with pytest.raises(asyncio.CancelledError):
                    await service

            assert cleaned.is_set()
            assert not path.exists()
