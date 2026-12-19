"""Verify installed provider selection and effective invocation options."""

from __future__ import annotations

import asyncio
import json
import sys
import tomllib
from pathlib import Path

import pytest
from pydantic import ValidationError

from agentmesh.runtimes.harness.claude import ClaudeCode
from agentmesh.runtimes.harness.codex import Codex
from agentmesh.runtimes.harness.cursor import Cursor
from agentmesh.runtimes.launch import Child
from agentmesh.spawner import Launch, load_harness
from tests.toolkit.harnesses import Harnesses, cli_launch
from tests.toolkit.processes import guard_process_test, kill


@pytest.mark.parametrize(
    ("name", "cls", "options"),
    [
        ("codex", Codex, {"reasoning_effort": "high"}),
        ("claude", ClaudeCode, {"effort": "medium", "max_budget_usd": 1.5}),
        ("cursor", Cursor, {"model": "model[high]"}),
    ],
)
def test_installed_options(name: str, cls: type, options: dict) -> None:
    assert load_harness(name).model_validate(options) == cls(**options)
    for invalid in (
        {"model": "-flag"},
        {"extra": True},
        {"model": " "},
        {"model": 123},
    ):
        with pytest.raises(ValidationError):
            cls.model_validate(invalid)


def test_unknown_provider() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        load_harness("missing")


@pytest.mark.parametrize("provider", [Codex(), ClaudeCode()])
async def test_rejects_failed_terminal_result(
    provider: Codex | ClaudeCode, tmp_path: Path
) -> None:
    async with provider.bind(cli_launch(tmp_path)) as command:
        assert "--model" not in command.arguments(None)
        assert "saved-session" in command.arguments("saved-session")
        with pytest.raises(ValueError):
            command.read_session(
                b'{"type":"result","is_error":true,"session_id":"abc"}'
            )


@guard_process_test
async def test_stop_releases_stdout_held_by_descendant() -> None:
    program = """import subprocess,sys
child=subprocess.Popen([sys.executable,'-c','import signal;signal.pause()'])
print(child.pid,flush=True)
child.wait()
"""
    child = Child((sys.executable, "-c", program), {}, 0.1, group=True)
    proc = await child.spawn(asyncio.subprocess.DEVNULL, asyncio.subprocess.PIPE)
    try:
        assert proc.stdout is not None
        descendant = int(await proc.stdout.readline())
        try:
            await child.stop(proc)
            assert await proc.stdout.read() == b""
            assert proc.returncode is not None
        finally:
            kill(descendant)
    finally:
        await child.stop(proc)


def test_duplicate_or_broken_plugins_are_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dist = tmp_path / "example-1.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text("Name: example\nVersion: 1\n")
    (dist / "entry_points.txt").write_text(
        "[agent_mesh.harnesses.v1]\ncodex = missing_provider:Broken\nbroken = missing_provider:Broken\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    assert load_harness("claude") is ClaudeCode
    with pytest.raises(ValueError, match="exactly one"):
        load_harness("codex")
    with pytest.raises(ModuleNotFoundError):
        load_harness("broken")


@pytest.mark.parametrize("previous", [None, "existing"])
async def test_codex_approves_only_granted_mesh_tools(
    tmp_path: Path, previous: str | None
) -> None:
    tools = ("send_message", "list_agents")
    launch = Launch(
        "worker", "role", tmp_path, tmp_path, tmp_path, {}, ("shim",), tools
    )
    async with Codex().bind(launch) as command:
        args = command.arguments(previous)
        config = tomllib.loads("\n".join(arg for arg in args if "=" in arg))
        assert config["mcp_servers"]["mesh"]["tools"] == {
            tool: {"approval_mode": "approve"} for tool in tools
        }
        assert "approval_policy" not in config


@pytest.mark.parametrize("trusted", [False, True])
async def test_cursor_workspace_trust(tmp_path: Path, trusted: bool) -> None:
    workspace = tmp_path / "work"
    workspace.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(workspace, target_is_directory=True)
    launch = Launch(
        "worker",
        "role",
        Harnesses(tmp_path).binary,
        alias,
        tmp_path,
        {},
        ("shim",),
        ("send_message",),
        trust_workspace=trusted,
    )
    policy = workspace / ".cursor/cli.json"
    async with Cursor().bind(launch) as command:
        assert json.loads(policy.read_text()) == {
            "permissions": {"allow": ["Mcp(mesh:send_message)"], "deny": []}
        }
        for session in (None, "saved-session"):
            args = command.arguments(session)
            assert args[args.index("--workspace") + 1] == str(workspace.resolve())
            assert ("--trust" in args) is trusted
            assert "--approve-mcps" in args
            assert not {"--force", "-f", "--yolo"}.intersection(args)
    assert not policy.exists()


@pytest.mark.parametrize(("skills", "tools"), [(False, ""), (True, "Skill")])
async def test_claude_tools_follow_declared_skills(
    tmp_path: Path, skills: bool, tools: str
) -> None:
    launch = Launch(
        "worker",
        "role",
        tmp_path,
        tmp_path,
        tmp_path,
        {},
        ("shim",),
        ("send_message",),
        skills=skills,
    )
    async with ClaudeCode().bind(launch) as command:
        args = command.arguments(None)
        assert args[args.index("--tools") + 1] == tools
        assert "Bash" not in args
        assert "Edit" not in args


@pytest.mark.parametrize(
    ("provider", "output"),
    [
        (
            Codex(),
            (
                b'{"type":"thread.started","thread_id":"abc"}\n'
                b'{"type":"turn.completed","usage":{"input_tokens":true,'
                b'"cached_input_tokens":3,"output_tokens":-1}}'
            ),
        ),
        (
            ClaudeCode(),
            (
                b'{"type":"result","session_id":"abc","is_error":false,'
                b'"total_cost_usd":true,"usage":{"input_tokens":9223372036854775808,'
                b'"cache_read_input_tokens":3,"output_tokens":"6"}}'
            ),
        ),
    ],
)
async def test_bad_measurements_do_not_discard_a_valid_turn(
    provider: Codex | ClaudeCode, output: bytes, tmp_path: Path
) -> None:
    async with provider.bind(cli_launch(tmp_path)) as command:
        result = command.read_session(output)
    assert result.session == "abc"
    assert result.usage == {"cached_input_tokens": 3}
    assert result.cost is None
