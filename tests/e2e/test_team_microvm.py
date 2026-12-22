"""A MicroVM Team refuses unsupported placement before any guest starts."""

from __future__ import annotations

import platform
from pathlib import Path

import pytest

from agentmesh import AskError, Team, claude, codex, cursor, microvm

PROVIDER_ENV = {"CODEX_API_KEY": "scripted", "ANTHROPIC_API_KEY": "scripted"}


class TestTeamMicroVM:
    async def test_linux_or_intel_start_names_apple_silicon(self) -> None:
        if platform.system() == "Darwin" and platform.machine() == "arm64":
            pytest.skip("Apple silicon reports a missing asset instead")
        team = Team("factory", placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="Apple silicon"):
            await team.ask("reverse")

    async def test_cursor_member_fails_start_and_names_cursor(self) -> None:
        team = Team("factory", placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", cursor("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="Cursor"):
            await team.ask("reverse")

    async def test_missing_codex_key_fails_start_and_names_the_key(self) -> None:
        team = Team(
            "factory", placement=microvm(), env={"ANTHROPIC_API_KEY": "scripted"}
        )
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="CODEX_API_KEY"):
            await team.ask("reverse")

    async def test_missing_claude_key_fails_start_and_names_the_key(self) -> None:
        team = Team("factory", placement=microvm(), env={"CODEX_API_KEY": "scripted"})
        team.add("reviewer", claude("review"), peers=[])
        team.entry("reviewer")
        with pytest.raises(AskError, match="ANTHROPIC_API_KEY"):
            await team.ask("review")

    async def test_apple_silicon_missing_asset_names_the_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        if platform.system() != "Darwin" or platform.machine() != "arm64":
            pytest.skip("missing-asset proof runs on Apple silicon")
        monkeypatch.chdir(tmp_path)
        team = Team("factory", placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="missing VM asset vfkit"):
            await team.ask("reverse")
