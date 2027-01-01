"""A declared team can spawn Codex, Claude, and Cursor members."""

from __future__ import annotations

from pathlib import Path

import pytest

from tachles import AskError, Team, ask, claude, codex, cursor
from tachles.database.tasks import JOURNAL_DIRECTORY
from tachles.runtimes.harness.claude import ClaudeCode
from tachles.runtimes.harness.codex import Codex
from tachles.runtimes.harness.cursor import Cursor
from tachles.sidecar.notices import NO_REPLY, NoticeKind
from tachles.spawner.declare import HarnessMember
from tests.toolkit.harnesses import Harnesses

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
