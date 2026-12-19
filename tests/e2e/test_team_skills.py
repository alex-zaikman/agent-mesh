"""Declared skill paths are copied into each harness discovery directory."""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path

import pytest

from agentmesh import AskError, Team, claude, codex, cursor
from agentmesh.runtimes.harness.claude import ClaudeCode
from agentmesh.runtimes.harness.codex import Codex
from agentmesh.runtimes.harness.cursor import Cursor
from agentmesh.spawner.declare import SKILL_FILE, HarnessMember
from tests.toolkit.harnesses import Harnesses

SKILL_NAME = "echo-skill"
OTHER_SKILL = "plan-skill"
LEFTOVER = "leftover-skill"
HELPERS = {"codex": codex, "claude": claude, "cursor": cursor}


def write_skill(root: Path, name: str = SKILL_NAME) -> Path:
    path = root / name
    path.mkdir(parents=True)
    (path / SKILL_FILE).write_text(name)
    return path


def scripted_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, command: str) -> None:
    clients = Harnesses(tmp_path)
    monkeypatch.setenv("PATH", clients.path_with(**{command: clients.binary}))


def member_home(home: Path, name: str = "echo") -> Path:
    return home / name / "state" / "home"


def member_work(home: Path, name: str = "echo") -> Path:
    return home / name / "work"


def declared(harness: str, skill: Path) -> HarnessMember:
    return HELPERS[harness]("echo", skills=skill)


def installed_skill(harness: str, home: Path) -> Path:
    match harness:
        case "codex":
            return member_home(home) / ".agents" / "skills" / SKILL_NAME
        case "claude":
            return member_home(home) / ".claude" / "skills" / SKILL_NAME
        case "cursor":
            return member_work(home) / ".cursor" / "skills" / SKILL_NAME
        case _:
            raise AssertionError(harness)


def git_env() -> dict[str, str]:
    return {
        key: value for key, value in os.environ.items() if not key.startswith("GIT_")
    }


def leftover_skills(harness: str, home: Path) -> tuple[Path, ...]:
    primary = installed_skill(harness, home).with_name(LEFTOVER)
    match harness:
        case "codex":
            extras = (
                member_work(home) / ".agents" / "skills" / LEFTOVER,
                member_work(home) / ".codex" / "skills" / LEFTOVER,
                member_home(home) / ".codex" / "skills" / LEFTOVER,
            )
        case "claude":
            extras = (member_work(home) / ".claude" / "skills" / LEFTOVER,)
        case "cursor":
            extras = (
                member_work(home) / ".agents" / "skills" / LEFTOVER,
                member_work(home) / ".claude" / "skills" / LEFTOVER,
                member_work(home) / ".codex" / "skills" / LEFTOVER,
                member_work(home) / ".grok" / "skills" / LEFTOVER,
                member_home(home) / ".cursor" / "skills" / LEFTOVER,
                member_home(home) / ".agents" / "skills" / LEFTOVER,
                member_home(home) / ".claude" / "skills" / LEFTOVER,
                member_home(home) / ".codex" / "skills" / LEFTOVER,
                member_home(home) / ".grok" / "skills" / LEFTOVER,
                member_home(home) / ".cursor" / "skills-cursor" / LEFTOVER,
            )
        case _:
            raise AssertionError(harness)
    return (primary, *extras)


class TestTeamSkills:
    @pytest.mark.parametrize(
        ("harness", "command"),
        [
            ("codex", Codex.command),
            ("claude", ClaudeCode.command),
            ("cursor", Cursor.command),
        ],
    )
    async def test_declared_skill_is_copied_into_the_cli_discovery_path(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        harness: str,
        command: str,
    ) -> None:
        scripted_cli(tmp_path, monkeypatch, command)
        skill = write_skill(tmp_path)
        home = tmp_path / "factory"
        team = Team("echo", home=home)
        team.add("echo", declared(harness, skill))
        try:
            assert await team.ask("hello") == "hello"
        finally:
            await team.close()
        copied = installed_skill(harness, home)
        assert (copied / SKILL_FILE).read_text() == SKILL_NAME
        assert not copied.is_symlink()

    @pytest.mark.parametrize(
        ("harness", "command"),
        [
            ("codex", Codex.command),
            ("claude", ClaudeCode.command),
            ("cursor", Cursor.command),
        ],
    )
    async def test_listed_skill_paths_are_all_copied(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        harness: str,
        command: str,
    ) -> None:
        scripted_cli(tmp_path, monkeypatch, command)
        first = write_skill(tmp_path / "one")
        second = write_skill(tmp_path / "two", OTHER_SKILL)
        home = tmp_path / "factory"
        team = Team("echo", home=home)
        team.add("echo", HELPERS[harness]("echo", skills=[first, second]))
        try:
            assert await team.ask("hello") == "hello"
        finally:
            await team.close()
        destination = installed_skill(harness, home).parent
        assert (destination / SKILL_NAME / SKILL_FILE).read_text() == SKILL_NAME
        assert (destination / OTHER_SKILL / SKILL_FILE).read_text() == OTHER_SKILL

    @pytest.mark.parametrize(
        ("harness", "command"),
        [
            ("codex", Codex.command),
            ("claude", ClaudeCode.command),
            ("cursor", Cursor.command),
        ],
    )
    async def test_reused_home_drops_a_leftover_discovery_skill(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        harness: str,
        command: str,
    ) -> None:
        scripted_cli(tmp_path, monkeypatch, command)
        skill = write_skill(tmp_path)
        home = tmp_path / "factory"
        planted = leftover_skills(harness, home)
        for path in planted:
            path.mkdir(parents=True)
            (path / SKILL_FILE).write_text(LEFTOVER)
        team = Team("echo", home=home)
        team.add("echo", declared(harness, skill))
        try:
            assert await team.ask("hello") == "hello"
        finally:
            await team.close()
        remaining = [path for path in planted if path.exists()]
        assert remaining == []

    async def test_claude_start_keeps_ancestor_skills_outside_the_workspace(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scripted_cli(tmp_path, monkeypatch, ClaudeCode.command)
        skill = write_skill(tmp_path)
        home = tmp_path / "factory"
        ancestor = home / ".claude" / "skills" / LEFTOVER
        ancestor.mkdir(parents=True)
        (ancestor / SKILL_FILE).write_text(LEFTOVER)
        team = Team("echo", home=home)
        team.add("echo", declared("claude", skill))
        try:
            assert await team.ask("hello") == "hello"
        finally:
            await team.close()
        workspace = member_work(home)
        toplevel = await asyncio.to_thread(
            subprocess.run,
            ["git", "rev-parse", "--show-toplevel"],
            cwd=workspace,
            check=True,
            capture_output=True,
            text=True,
            env=git_env(),
        )
        assert ancestor.exists()
        assert Path(toplevel.stdout.strip()).resolve() == workspace.resolve()

    async def test_missing_skill_path_fails_start_and_names_the_path(
        self, tmp_path: Path
    ) -> None:
        missing = tmp_path / "missing-skill"
        team = Team("echo")
        team.add("echo", codex("echo", skills=missing))
        with pytest.raises(AskError, match=str(missing.resolve())):
            await team.ask("hello")

    async def test_skill_path_without_skill_file_fails_start(
        self, tmp_path: Path
    ) -> None:
        empty = tmp_path / SKILL_NAME
        empty.mkdir()
        team = Team("echo")
        team.add("echo", claude("echo", skills=empty))
        with pytest.raises(AskError, match=str(empty.resolve())):
            await team.ask("hello")

    async def test_duplicate_skill_directory_names_fail_start(
        self, tmp_path: Path
    ) -> None:
        first = write_skill(tmp_path / "one")
        second = write_skill(tmp_path / "two")
        team = Team("echo")
        team.add("echo", cursor("echo", skills=[first, second]))
        with pytest.raises(AskError, match="duplicate skill name") as failed:
            await team.ask("hello")
        assert str(first) in str(failed.value)
        assert str(second) in str(failed.value)

    async def test_home_inside_a_git_work_tree_fails_start(
        self, tmp_path: Path
    ) -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        await asyncio.to_thread(
            subprocess.run,
            ["git", "init"],
            cwd=repo,
            check=True,
            capture_output=True,
            env=git_env(),
        )
        assert (repo / ".git").exists()
        home = repo / "factory"
        team = Team("echo", home=home)
        team.add("echo", codex("echo"))
        with pytest.raises(AskError, match="git work tree"):
            await team.ask("hello")

    async def test_a_string_skills_value_is_one_path(
        self, managed_broker: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scripted_cli(tmp_path, monkeypatch, Codex.command)
        skill = write_skill(tmp_path)
        home = tmp_path / "factory"
        team = Team("echo", home=home)
        team.add("echo", codex("echo", skills=str(skill)))
        try:
            assert await team.ask("hello") == "hello"
        finally:
            await team.close()
        copied = member_home(home) / ".agents" / "skills" / SKILL_NAME / SKILL_FILE
        assert copied.read_text() == SKILL_NAME
