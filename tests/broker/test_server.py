"""A local server starts ready, stops when its block is left, and cleans up."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import signal
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest

from agentmesh.broker.errors import ServerStartError
from agentmesh.broker.server import (
    HOST,
    RunningServer,
    ServerInfo,
    ServerLog,
    local_server,
    logger,
    server_info,
)
from tests.toolkit.binary import VERSION
from tests.toolkit.executables import StandIn
from tests.toolkit.logs import first_record
from tests.toolkit.processes import HUNG_TEST_GUARD, is_running
from tests.toolkit.servers import hold_open, pinned


class TestLocalServer:
    async def test_wait_requires_process_ownership(
        self, nats_server: RunningServer
    ) -> None:
        borrowed = replace(nats_server, _process=None)
        with pytest.raises(RuntimeError, match="does not own"):
            await borrowed.wait_exited()

    async def test_a_buffered_line_is_kept_when_the_wait_times_out(self) -> None:
        log = ServerLog()
        waiting = asyncio.create_task(log.until(0, ("Reloaded",), 0.2))
        for _ in range(50):
            await asyncio.sleep(0)
            if log._waiters:
                break
        assert log._waiters
        # Buffered without waking the waiter: the deadline then wins the race.
        log._lines.append("Reloaded server configuration")
        assert await waiting == "Reloaded server configuration"

    async def test_started_server_answers_with_the_pinned_version_on_loopback(
        self, nats_server: RunningServer
    ) -> None:
        greeting = await server_info(nats_server.port)

        assert (nats_server.url, greeting) == (
            f"nats://{HOST}:{nats_server.port}",
            ServerInfo(version=VERSION, host=HOST, jetstream=False),
        )

    async def test_jetstream_server_reports_jetstream_and_has_a_store(
        self, jetstream_server: RunningServer
    ) -> None:
        greeting = await server_info(jetstream_server.port)

        assert jetstream_server.store_dir is not None
        assert (greeting, jetstream_server.store_dir.is_dir()) == (
            ServerInfo(version=VERSION, host=HOST, jetstream=True),
            True,
        )

    async def test_two_servers_have_different_ports(
        self, nats_server: RunningServer, jetstream_server: RunningServer
    ) -> None:
        assert nats_server.port != jetstream_server.port

    async def test_configured_port_is_used(self, free_port: int) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned(port=free_port)) as server:
                assert server.port == free_port

    async def test_after_the_block_the_process_is_gone_and_the_port_refuses(
        self,
    ) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()) as server:
                pass

            assert not is_running(server.pid)
            with pytest.raises(ConnectionRefusedError):
                await server_info(server.port)

    async def test_store_the_broker_created_is_gone_after_the_block(self) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned(jetstream=True)) as server:
                store = server.store_dir

        assert store is not None
        assert not store.parent.exists()

    @pytest.mark.parametrize(
        "spelled",
        [
            pytest.param(Path.absolute, id="absolute"),
            pytest.param(Path, id="relative"),
        ],
    )
    async def test_named_store_is_kept_after_the_block(
        self,
        spelled: Callable[[Path], Path],
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.chdir(tmp_path)

        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(
                pinned(jetstream=True, store_dir=spelled(Path("store")))
            ):
                pass

        assert (tmp_path / "store" / "jetstream").is_dir()

    async def test_held_port_fails_the_start_with_the_server_reason(
        self, held_port: int
    ) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            with pytest.raises(
                ServerStartError, match="address already in use"
            ) as error:
                async with local_server(pinned(port=held_port)):
                    pass

        assert error.value.pid is not None
        assert not is_running(error.value.pid)

    async def test_missing_executable_fails_the_start(self, tmp_path: Path) -> None:
        missing = tmp_path / "missing-server"

        with pytest.raises(ServerStartError, match=re.escape(str(missing))):
            async with local_server(pinned(executable=missing)):
                pass

    async def test_process_never_ready_is_killed(
        self, idle_executable: StandIn
    ) -> None:
        config = pinned(executable=idle_executable.executable, ready_timeout=0)

        async with asyncio.timeout(HUNG_TEST_GUARD):
            with pytest.raises(ServerStartError) as error:
                async with local_server(config):
                    pass

        assert error.value.pid is not None
        assert not is_running(error.value.pid)

    async def test_listening_line_without_a_greeting_fails_the_start(
        self, silent_executable: StandIn
    ) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            with pytest.raises(ServerStartError, match="did not greet") as error:
                async with local_server(
                    pinned(executable=silent_executable.executable)
                ):
                    pass

        assert error.value.pid is not None
        assert not is_running(error.value.pid)

    async def test_server_ignoring_the_stop_signal_is_killed_and_its_store_removed(
        self, stubborn_executable: StandIn
    ) -> None:
        config = pinned(
            executable=stubborn_executable.executable, jetstream=True, stop_timeout=0
        )

        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(config) as server:
                pass

        assert server.store_dir is not None
        assert (is_running(server.pid), server.store_dir.exists()) == (False, False)

    async def test_forced_kill_is_logged_as_one_warning(
        self, stubborn_executable: StandIn, caplog: pytest.LogCaptureFixture
    ) -> None:
        config = pinned(executable=stubborn_executable.executable, stop_timeout=0)
        caplog.set_level(logging.DEBUG, logger=logger.name)

        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(config) as server:
                pid = server.pid

        assert [
            (record.name, record.levelno, record.getMessage())
            for record in caplog.records
        ] == [
            (
                logger.name,
                logging.WARNING,
                f"server {pid} ignored the stop signal for 0.0 s; killing it",
            )
        ]

    async def test_clean_stop_logs_nothing(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.DEBUG, logger=logger.name)

        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned()):
                pass

        assert caplog.records == []

    async def test_server_killed_from_outside_is_cleaned_up_without_an_error(
        self,
    ) -> None:
        async with asyncio.timeout(HUNG_TEST_GUARD):
            async with local_server(pinned(jetstream=True)) as server:
                os.kill(server.pid, signal.SIGKILL)

        assert server.store_dir is not None
        assert not server.store_dir.exists()

    async def test_error_in_the_block_stops_the_server_and_passes_through(
        self,
    ) -> None:
        raised = LookupError("raised in the block")

        async with asyncio.timeout(HUNG_TEST_GUARD):
            with pytest.raises(LookupError) as error:
                async with local_server(pinned()) as server:
                    raise raised

        assert (error.value, is_running(server.pid)) == (raised, False)

    async def test_cancelled_task_stops_the_server(self) -> None:
        opened: asyncio.Future[RunningServer] = asyncio.Future()

        async with asyncio.timeout(HUNG_TEST_GUARD):
            task = asyncio.create_task(hold_open(pinned(), opened))
            server = await opened
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert not is_running(server.pid)

    async def test_task_cancelled_during_the_start_leaves_no_process(
        self, idle_executable: StandIn
    ) -> None:
        config = pinned(executable=idle_executable.executable)

        async with asyncio.timeout(HUNG_TEST_GUARD):
            task = asyncio.create_task(hold_open(config, asyncio.Future()))
            pid = await idle_executable.started()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert not is_running(pid)

    async def test_task_cancelled_again_during_the_stop_leaves_no_process(
        self,
        stubborn_executable: StandIn,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        opened: asyncio.Future[RunningServer] = asyncio.Future()
        config = pinned(executable=stubborn_executable.executable)
        caplog.set_level(logging.DEBUG, logger=logger.name)

        async with asyncio.timeout(HUNG_TEST_GUARD):
            task = asyncio.create_task(hold_open(config, opened))
            server = await opened
            task.cancel()
            await stubborn_executable.signalled()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert (is_running(server.pid), caplog.records) == (False, [])

    async def test_task_cancelled_after_the_kill_leaves_no_process(
        self, stubborn_executable: StandIn
    ) -> None:
        opened: asyncio.Future[RunningServer] = asyncio.Future()
        config = pinned(executable=stubborn_executable.executable, stop_timeout=0)

        async with asyncio.timeout(HUNG_TEST_GUARD):
            with first_record(logger) as killing:
                task = asyncio.create_task(hold_open(config, opened))
                server = await opened
                task.cancel()
                await killing.wait()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

        assert not is_running(server.pid)
