"""Daemon interruption, direct-child exit, and shared shutdown."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import pytest

from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES
from agentmesh.runtimes.daemon import (
    DaemonClosure,
    DaemonInterrupted,
    DaemonPhase,
    DaemonRuntime,
)
from agentmesh.runtimes.errors import LifecycleError
from tests.toolkit.daemons import WAKE_TIMEOUT, DaemonProgram
from tests.toolkit.processes import guard_process_test, is_running
from tests.toolkit.tasks import CompletionGate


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
        ("gate", "phase", "accepted"),
        [
            (("exit with descendant",), DaemonPhase.ACCEPTANCE, False),
            (("accepted", "exit with descendant"), DaemonPhase.COMPLETION, True),
        ],
    )
    @guard_process_test
    async def test_direct_child_exit_interrupts_even_with_inherited_stdio(
        self,
        daemon: DaemonProgram,
        ready_daemon: tuple[DaemonRuntime, int],
        gate: tuple[str, ...],
        phase: DaemonPhase,
        accepted: bool,
    ) -> None:
        runtime, pid = ready_daemon
        receipt = asyncio.Event()
        turn = daemon.task(runtime.wake("once", receipt=receipt))
        await daemon.command("read")
        observation = await daemon.observe("turn")
        for command in gate[:-1]:
            await daemon.command(command)
            await receipt.wait()
        await daemon.command(gate[-1])
        descendant = int((await daemon.observe("descendant"))["pid"])

        with pytest.raises(DaemonInterrupted) as interrupted:
            await turn
        assert interrupted.value.closure.phase is phase
        assert interrupted.value.closure.status == 17
        assert receipt.is_set() == accepted
        assert not is_running(pid)
        assert is_running(descendant)
        with pytest.raises(LifecycleError):
            await runtime.wake("once")
        assert daemon.turns == [{"kind": "turn", **observation}]

        await daemon.command("release")
        assert await daemon.observe("channel closed") == {"eof": True}
        await daemon.wait_peer_closed()

    @guard_process_test
    async def test_parsed_done_wins_when_child_exit_is_observed_before_wake_returns(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, pid = ready_daemon
        gate = CompletionGate()
        receipt = asyncio.Event()

        async def wake() -> None:
            with gate.hold_next_task():
                await runtime.wake("finishes", receipt=receipt)

        turn = daemon.task(wake())
        try:
            await daemon.command("read")
            await daemon.observe("turn")
            await daemon.command("accepted")
            await receipt.wait()
            await daemon.command("done")
            await gate.completed.wait()

            await daemon.command("exit with descendant")
            await daemon.observe("descendant")
            closure = await runtime.wait_closed()
            assert (closure.status, closure.interrupted) == (17, False)
            assert not turn.done()
            assert not is_running(pid)
        finally:
            gate.release()

        await turn
        with pytest.raises(LifecycleError):
            await runtime.wake("late")
        await daemon.command("release")
        await daemon.wait_peer_closed()

    @guard_process_test
    async def test_idle_reply_stream_eof_retires_the_live_child(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, pid = ready_daemon
        await daemon.command("close replies")
        closure = await runtime.wait_closed()
        assert (closure.phase, closure.reason, closure.interrupted) == (
            DaemonPhase.IDLE,
            "control channel closed",
            False,
        )
        assert not is_running(pid)

    @guard_process_test
    async def test_unsolicited_replies_are_rejected_before_the_next_wake(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, pid = ready_daemon
        advance = b'{"type":"accepted","id":1}\n{"type":"done","id":1}\n'
        await daemon.command("reply", advance.hex())

        closure = await runtime.wait_closed()
        assert closure.reason == "unsolicited daemon reply"
        assert not is_running(pid)
        receipt = asyncio.Event()
        with pytest.raises(LifecycleError):
            await runtime.wake("never sent", receipt=receipt)
        assert not receipt.is_set()

    @guard_process_test
    async def test_queued_replies_cannot_complete_a_wake_before_selector_delivery(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, pid = ready_daemon
        receipt = asyncio.Event()
        await daemon.queue_reply_before_poll(
            b'{"type":"accepted","id":1}\n{"type":"done","id":1}\n'
        )
        with pytest.raises(LifecycleError):
            await runtime.wake("never sent", receipt=receipt)
        assert (await runtime.wait_closed()).reason == "unsolicited daemon reply"
        assert not receipt.is_set()
        assert not is_running(pid)

    @guard_process_test
    async def test_reply_at_exactly_the_inbound_limit_is_valid(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, _ = ready_daemon
        accepted = asyncio.Event()
        wake = daemon.task(runtime.wake("turn", receipt=accepted))
        await daemon.command("read")
        await daemon.observe("turn")
        reply = b'{"type":"accepted","id":1}'.ljust(MAX_ENVELOPE_BYTES - 1) + b"\n"
        await daemon.command("reply", reply.hex())
        await accepted.wait()
        await daemon.command("done")
        await wake

    @pytest.mark.parametrize(
        ("command", "reply", "message"),
        [
            ("reply", b"invalid\n", "malformed reply"),
            ("reply", b"\xff\n", "malformed reply"),
            (
                "reply",
                b'{"type":"accepted","id":1}'.ljust(MAX_ENVELOPE_BYTES) + b"\n",
                "byte limit",
            ),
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
    async def test_protocol_diagnostics_omit_payload_and_raw_reply(
        self,
        daemon: DaemonProgram,
        ready_daemon: tuple[DaemonRuntime, int],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        runtime, _ = ready_daemon
        payload = "private-payload-marker"
        raw_reply = b"private-reply-marker"
        turn = daemon.task(runtime.wake(payload))
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command("reply", (raw_reply + b"\n").hex())

        with pytest.raises(DaemonInterrupted, match="malformed reply") as failure:
            await turn
        assert "malformed reply" in caplog.text
        diagnostics = f"{failure.value} {caplog.text}"
        assert payload not in diagnostics
        assert raw_reply.decode() not in diagnostics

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
    async def test_cancellation_during_failure_cleanup_reports_interruption(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime(stop_timeout=WAKE_TIMEOUT)
        start = daemon.task(runtime.start())
        pid = int((await daemon.started(start))["pid"])
        await daemon.command("park on stop")
        await daemon.observe("armed")
        await daemon.command("ready")
        await start

        receipt = asyncio.Event()
        wake = daemon.task(runtime.wake("once", receipt=receipt))
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command("accepted")
        await receipt.wait()
        await daemon.command("reply", b'{"type":"done","id":2}\n'.hex())
        await daemon.observe("stopping")
        wake.cancel()
        await daemon.command("release")

        with pytest.raises(asyncio.CancelledError) as cancellation:
            await wake
        assert not is_running(pid)
        closure = await runtime.wait_closed()
        assert closure.interrupted
        assert str(closure) in cancellation.value.__notes__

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

        observer_entered = asyncio.Queue[None]()

        async def observe_closure() -> DaemonClosure:
            observer_entered.put_nowait(None)
            return await runtime.wait_closed()

        cancelled_observer = daemon.task(observe_closure())
        observer = daemon.task(observe_closure())
        await observer_entered.get()
        await observer_entered.get()
        cancelled_observer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled_observer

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
                assert not observer.done()
        finally:
            await daemon.command("release")

        await second
        assert not is_running(pid)
        with pytest.raises(asyncio.CancelledError):
            await first
        with pytest.raises(DaemonInterrupted) as interrupted:
            await turn
        assert interrupted.value.closure.requested
        assert await observer == interrupted.value.closure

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
