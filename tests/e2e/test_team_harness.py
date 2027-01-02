"""A declared team can spawn Codex, Claude, and Cursor members."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from tachles import AskError, Team, ask, claude, codex, cursor
from tachles.contract.conversation import Budget
from tachles.database.tasks import JOURNAL_DIRECTORY
from tachles.runtimes.harness.claude import ClaudeCode
from tachles.runtimes.harness.codex import Codex
from tachles.runtimes.harness.cursor import Cursor
from tachles.sidecar.notices import NO_REPLY, NoticeKind
from tachles.spawner.declare import HarnessMember
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.harnesses import Harnesses, wait_for_ask_error
from tests.toolkit.history import guards, hold_receipt, retained_team, wait_for_history
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.streams import OpenJetStream

REVERSE = "drawer"
REVERSED = "reward"


def scripted_clis(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *commands: str
) -> Harnesses:
    clients = Harnesses(tmp_path)
    monkeypatch.setenv(
        "PATH", clients.path_with(**{command: clients.binary for command in commands})
    )
    return clients


class TestTeamHarness:
    @pytest.mark.parametrize("outcome", ["result", "silent", "failure"])
    async def test_retained_harness_wait_settles_at_target(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        jetstream: OpenJetStream,
        outcome: str,
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, Codex.command)
        team = Team("factory")
        team.add("lead", codex("ask:developer"), peers=["developer"])
        team.entry("lead")
        home = tmp_path / "team"

        @team.agent(peers=["lead"])
        async def developer(text: str) -> str | None:
            if outcome == "failure":
                raise RuntimeError("private detail")
            return None if outcome == "silent" else text

        async with (
            guards(jetstream, 1) as (host,),
            retained_team(team, host, home),
            asyncio.timeout(HUNG_TEST_GUARD),
        ):
            budget = Budget(turns=2, timeout=5)
            if outcome == "result":
                assert await team.ask("check", budget=budget) == "check"
            else:
                with pytest.raises(AskError, match="turn_failed") as error:
                    await team.ask("check", budget=budget)
                assert "private detail" not in str(error.value)
                assert (
                    await wait_for_ask_error(home / "lead" / "work")
                    == NoticeKind.TURN_FAILED
                )

    async def test_new_host_ask_preserves_a_placed_harness_failure(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        jetstream: OpenJetStream,
        broker_relay: BrokerRelay,
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, Codex.command)
        team = Team("queue")
        team.add("lead", codex("ask:worker"), peers=["worker"])
        team.entry("lead")

        @team.agent(peers=["lead"])
        async def worker(text: str) -> str | None:
            return None if text == "placed" else text

        async with (
            guards(jetstream) as (host, reader),
            retained_team(team, host, tmp_path),
            asyncio.TaskGroup() as group,
        ):
            with hold_receipt(broker_relay, "worker"):
                await team.place("placed")
                await broker_relay.held.wait()
                await wait_for_history(reader, lambda tasks: bool(tasks[0].unanswered))
                result = group.create_task(team.ask("next"))
                await wait_for_history(reader, lambda tasks: len(tasks) == 2)
            assert (
                await wait_for_ask_error(tmp_path / "lead" / "work")
                == NoticeKind.TURN_FAILED
            )
            assert await result == "next"

    async def test_python_lead_asks_a_scripted_codex_developer(
        self, managed_broker: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, Codex.command)
        team = Team("factory")

        async def lead(task: str) -> str:
            return await ask("developer", task)

        team.add("lead", lead, peers=["developer"])
        team.add("developer", codex("reverse"), peers=["lead"])
        team.entry("lead")
        try:
            assert await team.ask(REVERSE) == REVERSED
        finally:
            await team.close()

    async def test_claude_lead_asks_a_python_peer_and_returns_the_result(
        self, managed_broker: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, ClaudeCode.command)
        team = Team("factory")

        async def developer(task: str) -> str:
            return task[::-1]

        team.add("lead", claude("ask:developer"), peers=["developer"])
        team.add("developer", developer, peers=["lead"])
        team.entry("lead")
        try:
            assert await team.ask(REVERSE) == REVERSED
        finally:
            await team.close()

    @pytest.mark.parametrize(
        ("lead_harness", "developer_harness", "commands"),
        [
            ("cursor", "codex", (Cursor.command, Codex.command)),
            ("claude", "cursor", (ClaudeCode.command, Cursor.command)),
        ],
    )
    async def test_two_harnesses_collaborate_through_mcp_ask(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        lead_harness: str,
        developer_harness: str,
        commands: tuple[str, str],
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, *commands)
        helpers = {"codex": codex, "claude": claude, "cursor": cursor}
        team = Team("factory")
        team.add("lead", helpers[lead_harness]("ask:developer"), peers=["developer"])
        team.add("developer", helpers[developer_harness]("reverse"), peers=["lead"])
        team.entry("lead")
        try:
            assert await team.ask(REVERSE) == REVERSED
        finally:
            await team.close()

    @pytest.mark.parametrize(
        ("member", "command"),
        [
            (codex("reverse"), Codex.command),
            (claude("reverse"), ClaudeCode.command),
            (cursor("reverse"), Cursor.command),
        ],
    )
    async def test_missing_cli_names_the_command(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        member: HarnessMember,
        command: str,
    ) -> None:
        monkeypatch.setenv("PATH", str(tmp_path))
        team = Team("factory")
        team.add("developer", member)
        with pytest.raises(AskError, match=f"{command} is not on PATH"):
            await team.ask(REVERSE)

    async def test_harness_named_for_the_journal_directory_fails_at_start(
        self, managed_broker: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, Codex.command)
        team = Team("echo")
        team.add(JOURNAL_DIRECTORY, codex("echo"))
        with pytest.raises(AskError, match=JOURNAL_DIRECTORY):
            await team.ask("hello")

    async def test_silent_harness_turn_fails_the_waiting_ask(
        self, managed_broker: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, Codex.command)
        team = Team("factory")

        async def lead(task: str) -> str:
            return await ask("developer", task)

        team.add("lead", lead, peers=["developer"])
        team.add("developer", codex("silent"), peers=["lead"])
        team.entry("lead")
        try:
            with pytest.raises(AskError) as failed:
                await team.ask(REVERSE)
            assert (
                str(failed.value) == f"developer {NoticeKind.TURN_FAILED} ({NO_REPLY})"
            )
        finally:
            await team.close()

    async def test_harness_entry_result_is_the_host_reply(
        self, managed_broker: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, Codex.command)
        team = Team("echo")
        team.add("echo", codex("echo"))
        try:
            assert await team.ask("hello") == "hello"
        finally:
            await team.close()

    async def test_caller_supplied_home_survives_close(
        self, managed_broker: Path, tmp_path: Path
    ) -> None:
        home = tmp_path / "factory"
        team = Team("echo", home=home)

        async def echo_agent(task: str) -> str:
            return task

        team.add("echo", echo_agent)
        try:
            assert await team.ask("hello") == "hello"
        finally:
            await team.close()
        assert home.is_dir()

    async def test_team_env_does_not_override_the_harness_home(
        self, managed_broker: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, Codex.command)
        team = Team(
            "echo",
            env={"HOME": str(tmp_path / "evil"), "CODEX_API_KEY": "test-key"},
        )
        team.add("echo", codex("echo"))
        try:
            assert await team.ask("hello") == "hello"
        finally:
            await team.close()
