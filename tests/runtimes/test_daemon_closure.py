"""Daemon interruption, direct-child exit, and shared shutdown."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import pytest

from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES
from agentmesh.runtimes.daemon import DaemonInterrupted, DaemonPhase, DaemonRuntime
from agentmesh.runtimes.errors import LifecycleError
from tests.toolkit.daemons import WAKE_TIMEOUT, DaemonProgram
from tests.toolkit.processes import guard_process_test, is_running


class TestDaemonClosure:
    @guard_process_test
    async def test_idle_exit_notifies_and_reaps_after_observer_cancellation(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, pid = ready_daemon
        observer_entered = asyncio.Event()

        async def observe() -> None:
            observer_entered.set()
            await runtime.wait_closed()

        observer = daemon.task(observe())
        await observer_entered.wait()
        observer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await observer

        turn = daemon.task(runtime.wake("still available"))
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command("accepted")
        await daemon.command("done")
        await turn

        await daemon.command("exit")
        closure = await runtime.wait_closed()
        assert (closure.requested, closure.phase, closure.status) == (
            False,
            DaemonPhase.IDLE,
            17,
        )
        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("late")

    @pytest.mark.parametrize(
        ("receive_acceptance", "phase"),
        [(False, DaemonPhase.ACCEPTANCE), (True, DaemonPhase.COMPLETION)],
    )
    @guard_process_test
    async def test_direct_child_exit_interrupts_even_with_inherited_stdio(
        self,
        daemon: DaemonProgram,
        ready_daemon: tuple[DaemonRuntime, int],
        receive_acceptance: bool,
        phase: DaemonPhase,
    ) -> None:
        runtime, pid = ready_daemon
        receipt = asyncio.Event()
        turn = daemon.task(runtime.wake("once", receipt=receipt))
        await daemon.command("read")
        observation = await daemon.observe("turn")
        if receive_acceptance:
            await daemon.command("accepted")
            await receipt.wait()
        await daemon.command("exit with descendant")
        descendant = int((await daemon.observe("descendant"))["pid"])

        with pytest.raises(DaemonInterrupted) as interrupted:
            await turn
        assert interrupted.value.closure.phase is phase
        assert interrupted.value.closure.status == 17
        assert receipt.is_set() == receive_acceptance
        assert not is_running(pid)
        assert is_running(descendant)
        with pytest.raises(LifecycleError):
            await runtime.wake("once")
        assert daemon.turns == [{"kind": "turn", **observation}]

        await daemon.command("release")
        assert await daemon.observe("channel closed") == {"eof": True}
        await daemon.wait_peer_closed()

    @guard_process_test
    async def test_done_before_exit_completes_the_turn(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, pid = ready_daemon
        receipt = asyncio.Event()
        turn = daemon.task(runtime.wake("finishes", receipt=receipt))
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command("accepted")
        await receipt.wait()
        await daemon.command("done")
        await turn

        await daemon.command("exit")
        closure = await runtime.wait_closed()
        assert (closure.status, closure.interrupted) == (17, False)
        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("late")

    @pytest.mark.parametrize(
        ("command", "reply", "message"),
        [
            ("reply", b"invalid\n", "malformed reply"),
            ("reply", b"\xff\n", "malformed reply"),
            ("reply", b"x" * MAX_ENVELOPE_BYTES + b"\n", "byte limit"),
            ("reply", b'{"type":"accepted","id":true}\n', "expected accepted"),
            ("reply", b'{"type":"accepted","id":2}\n', "expected accepted"),
            ("reply", b'{"type":"done","id":1}\n', "expected accepted"),
            ("partial reply", b'{"type":"accepted"', "control channel closed"),
        ],
        ids=["json", "utf8", "oversized", "boolean-id", "wrong-id", "order", "partial"],
    )
    @guard_process_test
    async def test_invalid_acceptance_interrupts_and_reaps(
        self,
        daemon: DaemonProgram,
        ready_daemon: tuple[DaemonRuntime, int],
        command: str,
        reply: bytes,
        message: str,
    ) -> None:
        runtime, pid = ready_daemon
        receipt = asyncio.Event()
        wake = daemon.task(runtime.wake("work", receipt=receipt))
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command(command, reply.hex())
        with pytest.raises(DaemonInterrupted, match=message):
            await wake
        assert not receipt.is_set()
        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("late")

    @guard_process_test
    async def test_stale_completion_interrupts_the_current_turn(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, pid = ready_daemon
        first = daemon.task(runtime.wake("first"))
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command("accepted")
        await daemon.command("done")
        await first

        receipt = asyncio.Event()
        second = daemon.task(runtime.wake("second", receipt=receipt))
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command("accepted")
        await receipt.wait()
        await daemon.command("reply", b'{"type":"done","id":1}\n'.hex())
        with pytest.raises(DaemonInterrupted, match="completion"):
            await second
        assert not is_running(pid)

    @guard_process_test
    async def test_wake_deadline_includes_a_blocked_write(
        self,
        daemon: DaemonProgram,
        ready_daemon: tuple[DaemonRuntime, int],
        advance_deadline: Callable[[float], None],
    ) -> None:
        runtime, pid = ready_daemon
        turn = daemon.task(runtime.wake("x" * (MAX_ENVELOPE_BYTES - 100)))
        await daemon.command("watch write")
        await daemon.observe("write readable")
        advance_deadline(WAKE_TIMEOUT)
        with pytest.raises(DaemonInterrupted, match="write: deadline expired"):
            await turn
        assert not is_running(pid)

    @guard_process_test
    async def test_acceptance_does_not_reset_wake_deadline(
        self,
        daemon: DaemonProgram,
        ready_daemon: tuple[DaemonRuntime, int],
        advance_deadline: Callable[[float], None],
    ) -> None:
        runtime, pid = ready_daemon
        receipt = asyncio.Event()
        wake = daemon.task(runtime.wake("once", receipt=receipt))
        await daemon.command("read")
        observation = await daemon.observe("turn")
        advance_deadline(WAKE_TIMEOUT / 2)
        await daemon.command("accepted")
        await receipt.wait()
        advance_deadline(WAKE_TIMEOUT / 2)
        with pytest.raises(DaemonInterrupted, match="completion: deadline expired"):
            await wake
        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("once")
        assert daemon.turns == [{"kind": "turn", **observation}]

    @guard_process_test
    async def test_wake_cancellation_reaps_without_replay(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, pid = ready_daemon
        wake = daemon.task(runtime.wake("once"))
        await daemon.command("read")
        observation = await daemon.observe("turn")
        wake.cancel()
        with pytest.raises(asyncio.CancelledError):
            await wake
        closure = await runtime.wait_closed()
        assert (closure.requested, closure.interrupted) == (False, True)
        assert not is_running(pid)
        with pytest.raises(LifecycleError):
            await runtime.wake("once")
        assert daemon.turns == [{"kind": "turn", **observation}]

    @guard_process_test
    async def test_concurrent_stop_and_repeated_cancellation_join_one_cleanup(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime(stop_timeout=WAKE_TIMEOUT)
        start = daemon.task(runtime.start())
        pid = int((await daemon.observe("started"))["pid"])
        await daemon.command("park on stop")
        await daemon.observe("armed")
        await daemon.command("ready")
        await start

        receipt = asyncio.Event()
        turn = daemon.task(runtime.wake("stop during turn", receipt=receipt))
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command("accepted")
        await receipt.wait()
        first = daemon.task(runtime.stop())
        await daemon.observe("stopping")

        joined = asyncio.Event()

        async def stop_again() -> None:
            joined.set()
            await runtime.stop()

        second = daemon.task(stop_again())
        await joined.wait()
        loop = asyncio.get_running_loop()
        try:
            for _ in range(2):
                first.cancel()
                checkpoint = asyncio.Event()
                loop.call_soon(checkpoint.set)
                await checkpoint.wait()
                assert not first.done()
                assert not second.done()
                assert not turn.done()
        finally:
            await daemon.command("release")

        await second
        assert not is_running(pid)
        with pytest.raises(asyncio.CancelledError):
            await first
        with pytest.raises(DaemonInterrupted) as interrupted:
            await turn
        assert interrupted.value.closure.requested
        assert await runtime.wait_closed() == interrupted.value.closure

    @guard_process_test
    async def test_stop_grace_kills_a_child_that_does_not_exit(
        self, daemon: DaemonProgram, advance_deadline: Callable[[float], None]
    ) -> None:
        runtime = daemon.runtime(stop_timeout=WAKE_TIMEOUT)
        start = daemon.task(runtime.start())
        pid = int((await daemon.observe("started"))["pid"])
        await daemon.command("park on stop")
        await daemon.observe("armed")
        await daemon.command("ready")
        await start

        stop = daemon.task(runtime.stop())
        await daemon.observe("stopping")
        assert is_running(pid)
        advance_deadline(WAKE_TIMEOUT)
        await stop

        assert not is_running(pid)
        assert (await runtime.wait_closed()).requested
