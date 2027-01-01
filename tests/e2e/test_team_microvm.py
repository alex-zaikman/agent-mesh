"""A MicroVM Team reports start failures and records a working Codex guest launch."""

from __future__ import annotations

import json
import os
import platform
from itertools import pairwise
from pathlib import Path

import pytest

from tachles import AskError, Team, claude, codex, cursor, microvm
from tachles.contract.relay import OPENAI_LOOPBACK_PORT, SOCKET_ENV

PROVIDER_ENV = {"CODEX_API_KEY": "scripted", "ANTHROPIC_API_KEY": "scripted"}


def plant_assets(root: Path) -> None:
    assets = root / ".tools" / "m19"
    assets.mkdir(parents=True)
    for name in ("vfkit", "kernel", "harness-initrd"):
        (assets / name).write_bytes(b"dummy")


def apple_silicon() -> bool:
    return platform.system() == "Darwin" and platform.machine() == "arm64"


def fail_docker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    docker = tmp_path / "bin" / "docker"
    docker.parent.mkdir()
    docker.write_text("#!/bin/sh\nexit 1\n")
    docker.chmod(0o755)
    monkeypatch.setenv(
        "PATH", f"{docker.parent}{os.pathsep}{os.environ.get('PATH', '')}"
    )


def codex_settings(home: Path, member: str) -> dict[str, str]:
    """The `-c key=value` settings recorded for the member's guest launch."""
    argv = json.loads((home / member / "input" / "launch.json").read_text())["argv"]
    pairs = (value for flag, value in pairwise(argv) if flag == "-c")
    return dict(pair.split("=", 1) for pair in pairs)


class TestTeamMicroVM:
    async def test_linux_or_intel_start_names_apple_silicon(self) -> None:
        if apple_silicon():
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
        if not apple_silicon():
            pytest.skip("missing-asset proof runs on Apple silicon")
        monkeypatch.chdir(tmp_path)
        team = Team("factory", placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="missing VM asset vfkit"):
            await team.ask("reverse")

    async def test_openai_api_key_on_linux_or_intel_does_not_fail_for_the_codex_key(
        self,
    ) -> None:
        if apple_silicon():
            pytest.skip("Apple silicon reports a missing asset instead")
        team = Team(
            "factory",
            placement=microvm(),
            env={"OPENAI_API_KEY": "scripted", "ANTHROPIC_API_KEY": "scripted"},
        )
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="Apple silicon"):
            await team.ask("reverse")

    async def test_openai_api_key_on_apple_silicon_does_not_fail_for_the_codex_key(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        if not apple_silicon():
            pytest.skip("missing-asset proof runs on Apple silicon")
        monkeypatch.chdir(tmp_path)
        team = Team(
            "factory",
            placement=microvm(),
            env={"OPENAI_API_KEY": "scripted", "ANTHROPIC_API_KEY": "scripted"},
        )
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="missing VM asset vfkit"):
            await team.ask("reverse")

    async def test_caller_supplied_home_can_start_again_after_close(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        if not apple_silicon():
            pytest.skip("home reuse reaches disk prep on Apple silicon")
        monkeypatch.chdir(tmp_path)
        plant_assets(tmp_path)
        fail_docker(tmp_path, monkeypatch)
        home = tmp_path / "factory"
        team = Team("factory", home=home, placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        try:
            with pytest.raises(
                AskError, match="docker could not build the member disk"
            ):
                await team.ask("reverse")
        finally:
            await team.close()
        restarted = Team("factory", home=home, placement=microvm(), env=PROVIDER_ENV)
        restarted.add("developer", codex("reverse"), peers=[])
        restarted.entry("developer")
        try:
            with pytest.raises(
                AskError, match="docker could not build the member disk"
            ):
                await restarted.ask("reverse")
        finally:
            await restarted.close()
        assert home.is_dir()

    async def test_docker_disk_build_failure_is_an_ask_error(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        if not apple_silicon():
            pytest.skip("disk build runs on Apple silicon")
        monkeypatch.chdir(tmp_path)
        plant_assets(tmp_path)
        fail_docker(tmp_path, monkeypatch)
        team = Team("factory", placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="docker could not build the member disk"):
            await team.ask("reverse")

    @pytest.mark.parametrize(
        ("setting", "expected"),
        [
            # Codex appends /responses, and the provider serves it under /v1.
            ("openai_base_url", f"http://127.0.0.1:{OPENAI_LOOPBACK_PORT}/v1"),
            # Codex hands an MCP server only the variables named here.
            ("mcp_servers.mesh.env_vars", json.dumps([SOCKET_ENV])),
        ],
    )
    async def test_codex_guest_launch_reaches_the_provider_and_the_mesh(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        setting: str,
        expected: str,
    ) -> None:
        if not apple_silicon():
            pytest.skip("the guest launch is recorded on Apple silicon")
        monkeypatch.chdir(tmp_path)
        plant_assets(tmp_path)
        fail_docker(tmp_path, monkeypatch)
        home = tmp_path / "factory"
        team = Team("factory", home=home, placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        try:
            with pytest.raises(AskError, match="docker could not build"):
                await team.ask("reverse")
        finally:
            await team.close()
        assert codex_settings(home, "developer")[setting] == expected
