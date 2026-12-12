"""A subprocess turn runs one child with the given environment and stdin."""

from __future__ import annotations

import asyncio
import errno
import logging
import math
import os
import traceback
from pathlib import Path
from uuid import uuid7

import pytest

from agentmesh.contract.trace import CORRELATION_ENV, DELIVERY_ENV
from agentmesh.contract.wire import UnknownFields
from agentmesh.logs.context import (
    child_correlation,
    correlation,
    current_delivery,
    message_context,
)
from agentmesh.runtimes.errors import ExitError, InputError, LaunchError, LifecycleError
from agentmesh.runtimes.subprocess import SubprocessRuntime, logger
from tests.toolkit.children import agent_program
from tests.toolkit.environment import WIRE_UNKNOWN_FIELDS
from tests.toolkit.messages import redelivery
from tests.toolkit.processes import HUNG_TEST_GUARD, is_running

# Larger than a default pipe buffer, so a child that does not read blocks the write.
_BLOCKED = "x" * (1024 * 1024)
_HOST_SENTINEL = "AGENTMESH_HOST_SENTINEL"
_PATH_SENTINEL = "secret-executable-path"


class TestSubprocessRuntime:
    async def test_child_recovers_the_original_delivery_context(
        self, tmp_path: Path
    ) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD), agent_program(tmp_path) as program:
            program.set_mode("echo")
            async with SubprocessRuntime(
                program.argv(), {DELIVERY_ENV: "stale"}, 5
            ) as runtime:
                with message_context(redelivery()):
                    expected = current_delivery()
                    await runtime.wake("one")
                await runtime.wake("two")
            first, second = program.invocations()
            with child_correlation(first.env):
                assert current_delivery() == expected
            assert DELIVERY_ENV not in second.env

    @pytest.mark.parametrize(
        "env",
        [
            pytest.param({}, id="empty"),
            pytest.param(
                {WIRE_UNKNOWN_FIELDS: UnknownFields.IGNORE.value},
                id="wire",
            ),
        ],
    )
    async def test_each_wake_runs_a_new_child_with_the_given_environment(
        self,
        env: dict[str, str],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(_HOST_SENTINEL, "from-host")
        monkeypatch.setenv(WIRE_UNKNOWN_FIELDS, UnknownFields.REJECT.value)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            program.set_mode("echo")
            caller_argv = program.argv()
            caller_env = dict(env)
            expected_argv = tuple(caller_argv)
            expected_env = dict(caller_env)
            runtime = SubprocessRuntime(caller_argv, caller_env, 5.0)
            caller_argv.append("extra")
            caller_env["MUTATED"] = "yes"
            await runtime.start()
            await runtime.wake("café")
            await runtime.wake("two")

        found = program.invocations()
        group = os.getpgid(0)
        assert len(found) == 2
        assert found[0].pid != found[1].pid
        for invocation, text in zip(found, ("café", "two"), strict=True):
            assert invocation.argv == expected_argv
            assert invocation.pgid == group
            assert invocation.stdin == text
            assert _HOST_SENTINEL not in invocation.env
            for key, value in expected_env.items():
                assert invocation.env[key] == value
            if not expected_env:
                assert WIRE_UNKNOWN_FIELDS not in invocation.env

    async def test_missing_executable_omits_the_path_and_a_later_turn_runs(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.DEBUG, logger=logger.name)
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path / _PATH_SENTINEL) as program,
        ):
            hidden = program.executable.with_name("stored-agent")
            program.executable.rename(hidden)
            runtime = SubprocessRuntime(program.argv(), {}, 5.0)
            await runtime.start()
            with pytest.raises(LaunchError) as caught:
                await runtime.wake("hi")
            hidden.rename(program.executable)
            program.set_mode("echo")
            await runtime.wake("back")

        rendered = "".join(traceback.format_exception(caught.value))
        logged = "\n".join(record.getMessage() for record in caplog.records)
        assert _PATH_SENTINEL not in rendered
        assert _PATH_SENTINEL not in logged
        assert caught.value.errno == errno.ENOENT
        assert caught.value.__cause__ is None
        assert caught.value.__suppress_context__
        invocations = program.invocations()
        assert len(invocations) == 1
        assert invocations[0].stdin == "back"
        assert _PATH_SENTINEL not in invocations[0].env
        assert invocations[0].argv == tuple(program.argv())

    async def test_nonzero_status_fails_the_turn_and_a_later_turn_runs(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            runtime = SubprocessRuntime(program.argv(), {}, 5.0)
            await runtime.start()
            program.set_mode("status 3")
            with pytest.raises(ExitError) as caught:
                await runtime.wake("no")
            program.set_mode("echo")
            await runtime.wake("yes")

        assert caught.value.status == 3
        assert [inv.stdin for inv in program.invocations()] == ["yes"]

    async def test_broken_input_fails_the_turn_and_a_later_turn_runs(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            runtime = SubprocessRuntime(program.argv(), {}, 5.0)
            await runtime.start()
            program.set_mode("close")
            with pytest.raises(InputError) as caught:
                await runtime.wake(_BLOCKED)
            program.set_mode("echo")
            await runtime.wake("yes")

        assert caught.value.errno == errno.EPIPE
        assert [inv.stdin for inv in program.invocations()] == ["yes"]

    async def test_cancelled_write_reaps_the_child_and_a_later_turn_runs(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            program.set_mode("hold")
            runtime = SubprocessRuntime(program.argv(), {}, 0.0)
            await runtime.start()
            wake = asyncio.create_task(runtime.wake(_BLOCKED))
            pid = await program.started()
            for _ in range(8):
                await asyncio.sleep(0)
            assert not wake.done()
            wake.cancel()
            with pytest.raises(asyncio.CancelledError):
                await wake
            assert not is_running(pid)
            program.set_mode("echo")
            await runtime.wake("yes")

        assert [inv.stdin for inv in program.invocations()] == ["yes"]

    async def test_another_task_runs_while_the_child_blocks_the_turn(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            program.set_mode("hold")
            runtime = SubprocessRuntime(program.argv(), {}, 0.0)
            steps: list[str] = []

            async def other() -> None:
                steps.append("other")

            async with runtime:
                wake = asyncio.create_task(runtime.wake("held"))
                pid = await program.started()
                companion = asyncio.create_task(other())
                await companion
                assert (wake.done(), is_running(pid), steps) == (
                    False,
                    True,
                    ["other"],
                )
            outcome = await asyncio.gather(wake, return_exceptions=True)
            assert len(outcome) == 1
            assert isinstance(outcome[0], LifecycleError)
            assert str(outcome[0]) == "runtime stopped during the turn"
            assert not is_running(pid)

    async def test_stop_reaps_a_blocked_child_while_another_task_runs(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            program.set_mode("hold")
            runtime = SubprocessRuntime(program.argv(), {}, 0.0)
            await runtime.start()
            steps: list[str] = []

            async def other() -> None:
                steps.append("other")

            wake = asyncio.create_task(runtime.wake("held"))
            pid = await program.started()
            companion = asyncio.create_task(other())
            await companion
            assert (wake.done(), is_running(pid), steps) == (False, True, ["other"])
            await runtime.stop()
            outcome = await asyncio.gather(wake, return_exceptions=True)
            assert len(outcome) == 1
            assert isinstance(outcome[0], LifecycleError)
            assert str(outcome[0]) == "runtime stopped during the turn"
            assert not is_running(pid)

    async def test_cancelling_the_block_reaps_the_child_and_rejects_a_later_wake(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            agent_program(tmp_path) as program,
        ):
            program.set_mode("hold")
            runtime = SubprocessRuntime(program.argv(), {}, 0.0)

            async def session() -> None:
                async with runtime:
                    await runtime.wake(_BLOCKED)

            task = asyncio.create_task(session())
            pid = await program.started()
            assert not task.done()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            assert not is_running(pid)
            with pytest.raises(LifecycleError):
                await runtime.wake("late")

    @pytest.mark.parametrize("argv", [[], ["agent"]], ids=["empty", "relative"])
    def test_argv_must_start_with_an_absolute_path(self, argv: list[str]) -> None:
        with pytest.raises(ValueError):
            SubprocessRuntime(argv, {}, 1.0)

    @pytest.mark.parametrize("timeout", [math.inf, math.nan, -0.1])
    def test_stop_timeout_must_be_finite_and_nonnegative(self, timeout: float) -> None:
        with pytest.raises(ValueError):
            SubprocessRuntime(["/agent"], {}, timeout)


async def test_child_environment_tracks_each_turn_without_leaking(
    tmp_path: Path,
) -> None:
    async with asyncio.timeout(HUNG_TEST_GUARD), agent_program(tmp_path) as program:
        program.set_mode("echo")
        identifier = uuid7()
        async with SubprocessRuntime(
            program.argv(), {CORRELATION_ENV: "stale"}, 5
        ) as runtime:
            with correlation(identifier):
                await runtime.wake("first")
            await runtime.wake("second")
        scoped, independent = program.invocations()
        assert (scoped.stdin, scoped.env[CORRELATION_ENV]) == ("first", str(identifier))
        assert independent.stdin == "second"
        assert CORRELATION_ENV not in independent.env
