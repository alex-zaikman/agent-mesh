"""Persistent turns, receipt ordering, and request validation."""

from __future__ import annotations

import asyncio
import os
from uuid import uuid7

import pytest

from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES
from agentmesh.contract.presets import collaboration
from agentmesh.logs.context import bind_trace, current_delivery, message_context
from agentmesh.runtimes.channel import encode_wake
from agentmesh.runtimes.daemon import DaemonRuntime
from agentmesh.runtimes.errors import LifecycleError
from agentmesh.runtimes.runtime import Runtime
from tests.toolkit.daemons import DaemonProgram
from tests.toolkit.messages import received, redelivery
from tests.toolkit.processes import guard_process_test


class TestDaemon:
    @guard_process_test
    async def test_durable_metadata_is_scoped_to_one_daemon_wake(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime()
        starting = daemon.task(runtime.start())
        await daemon.observe("started")
        await daemon.command("ready")
        await starting
        with message_context(redelivery()):
            expected = current_delivery()
            wake = daemon.task(runtime.wake("first"))
        await daemon.command("read")
        assert (await daemon.observe("turn"))["delivery"] == expected.model_dump(
            mode="json"
        )
        await daemon.command("accepted")
        await daemon.command("done")
        await wake
        wake = daemon.task(runtime.wake("second"))
        await daemon.command("read")
        assert "delivery" not in await daemon.observe("turn")
        await daemon.command("accepted")
        await daemon.command("done")
        await wake

    @guard_process_test
    async def test_two_wakes_complete_on_same_pid_after_separate_receipts(
        self, daemon: DaemonProgram, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("AGENTMESH_DAEMON_HOST_ONLY", "not for the child")
        runtime = daemon.runtime()
        start = daemon.task(runtime.start())
        started = await daemon.observe("started")
        assert started["pgid"] == os.getpgrp()
        assert "AGENTMESH_DAEMON_HOST_ONLY" not in started["env"]
        assert not start.done()
        await daemon.command("ready")
        await start

        first = "こんにちは\nsecond line\x00"
        accepted = asyncio.Event()
        identifier = uuid7()
        with bind_trace(identifier):
            wake = daemon.task(runtime.wake(first, receipt=accepted))
        await daemon.command("read")
        assert await daemon.observe("turn") == {
            "id": 1,
            "count": 1,
            "pid": started["pid"],
            "payload": first,
            "trace_id": identifier.hex,
        }
        assert not accepted.is_set()
        await daemon.command("accepted")
        await accepted.wait()
        assert not wake.done()
        await daemon.command("done")
        await wake

        iface: Runtime = runtime
        wake = daemon.task(iface.wake("second"))
        await daemon.command("read")
        assert await daemon.observe("turn") == {
            "id": 2,
            "count": 2,
            "pid": started["pid"],
            "payload": "second",
            "trace_id": None,
        }
        await daemon.command("accepted")
        await daemon.command("done")
        await wake

    @guard_process_test
    async def test_wake_before_readiness_does_not_send(
        self, daemon: DaemonProgram
    ) -> None:
        runtime = daemon.runtime()
        with pytest.raises(LifecycleError):
            await runtime.wake("before start")

        start = daemon.task(runtime.start())
        await daemon.observe("started")
        with pytest.raises(LifecycleError):
            await runtime.wake("before ready")
        await daemon.command("ready")
        await start

        turn = daemon.task(runtime.wake("first"))
        await daemon.command("read")
        assert (await daemon.observe("turn"))["payload"] == "first"
        await daemon.command("accepted")
        await daemon.command("done")
        await turn

    @guard_process_test
    async def test_overlapping_wake_does_not_send(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, _ = ready_daemon
        accepted = asyncio.Event()
        first = daemon.task(runtime.wake("first", receipt=accepted))
        await daemon.command("read")
        await daemon.observe("turn")
        await daemon.command("accepted")
        await accepted.wait()
        with pytest.raises(LifecycleError):
            await runtime.wake("overlap")
        await daemon.command("done")
        await first

        second = daemon.task(runtime.wake("second"))
        await daemon.command("read")
        assert (await daemon.observe("turn"))["payload"] == "second"
        await daemon.command("accepted")
        await daemon.command("done")
        await second

    def test_wake_with_a_grant_accepts_a_payload_that_fills_the_byte_limit(
        self,
    ) -> None:
        with message_context(received(grant=collaboration())):
            empty = encode_wake(1, "")
            fitted = encode_wake(1, "x" * (MAX_ENVELOPE_BYTES - len(empty)))

        assert len(fitted) == MAX_ENVELOPE_BYTES

    def test_wake_with_a_grant_rejects_a_payload_one_byte_over_the_limit(
        self,
    ) -> None:
        with message_context(received(grant=collaboration())):
            empty = encode_wake(1, "")
            with pytest.raises(ValueError, match="byte limit"):
                encode_wake(1, "x" * (MAX_ENVELOPE_BYTES - len(empty) + 1))

    def test_wake_without_a_grant_accepts_a_payload_that_fills_the_byte_limit(
        self,
    ) -> None:
        overhead = len(b'{"type":"wake","id":1,"payload":"","trace_id":null}\n')
        bare = encode_wake(1, "x" * (MAX_ENVELOPE_BYTES - overhead))

        assert len(bare) == MAX_ENVELOPE_BYTES

    def test_wake_with_a_grant_rejects_a_payload_that_fits_without_one(self) -> None:
        overhead = len(b'{"type":"wake","id":1,"payload":"","trace_id":null}\n')
        payload = "x" * (MAX_ENVELOPE_BYTES - overhead)
        with (
            message_context(received(grant=collaboration())),
            pytest.raises(ValueError, match="byte limit"),
        ):
            encode_wake(1, payload)

    @guard_process_test
    async def test_request_budget_counts_utf8_bytes_and_newline(
        self, daemon: DaemonProgram, ready_daemon: tuple[DaemonRuntime, int]
    ) -> None:
        runtime, _ = ready_daemon
        overhead = len(b'{"type":"wake","id":1,"payload":"","trace_id":null}\n')
        exact = "é" + "x" * (MAX_ENVELOPE_BYTES - overhead - len("é".encode()))
        with pytest.raises(ValueError, match="byte limit"):
            await runtime.wake(exact + "x")
        with pytest.raises(ValueError, match="UTF-8"):
            await runtime.wake("\ud800")

        wake = daemon.task(runtime.wake(exact))
        await daemon.command("read")
        assert (await daemon.observe("turn"))["payload"] == exact
        await daemon.command("accepted")
        await daemon.command("done")
        await wake
