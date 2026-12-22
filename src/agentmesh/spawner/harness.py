"""Resolve a trusted CLI launch into the existing runtime factory."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sysconfig
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from agentmesh.contract.approval import APPROVAL_OPTION, APPROVAL_TOOL
from agentmesh.contract.conversation import Budget
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.storage import STATE_OPTION, Op
from agentmesh.contract.storage import tools as state_tools
from agentmesh.contract.team import (
    ASK_TIMEOUT_OPTION,
    ASK_TOOL,
    DESTINATIONS,
    MANAGE_OPTION,
    PARTICIPANTS,
    SEND_TOOL,
    SOCKET_OPTION,
    VIEW_OPTION,
    WAKE_OPTION,
    Action,
)
from agentmesh.runtimes.harness.api import Harness, Launch, load_harness
from agentmesh.runtimes.harness.claude import ClaudeCode
from agentmesh.runtimes.harness.codex import Codex
from agentmesh.runtimes.harness.cursor import Cursor
from agentmesh.runtimes.harness.native import Gate, Report
from agentmesh.runtimes.harness.runner import Observer, Runner
from agentmesh.runtimes.lifecycle import Lifecycle
from agentmesh.sidecar.generation import LocalFactory, RuntimeFactory, StartedRuntime
from agentmesh.spawner.receivers import require_separate_receiver


@dataclass(frozen=True, kw_only=True)
class HarnessConfig:
    executable: Path
    shim: Path
    role: str
    workspace: Path
    state_dir: Path
    env: Mapping[str, str]
    trust_workspace: bool = False
    native_approvals: bool = False
    agent_telemetry_endpoint: str | None = None
    skills: tuple[Path, ...] | None = None


@dataclass(frozen=True)
class HarnessSpec:
    contract: SpawnContract
    config: HarnessConfig
    provider: Harness
    view: Path | None
    actions: frozenset[Action]
    on_turn: Observer | None
    authority: str
    fresh: bool
    approvals: bool = False
    gate: Gate | None = None
    report: Report | None = None
    ask_timeout: float = Budget().timeout


type RuntimeBuilder = Callable[[HarnessSpec], RuntimeFactory]

# The console script that pyproject.toml installs for agentmesh.bridge.cli.
SHIM_COMMAND = "agent-mesh-mcp"


def installed_config(
    harness: str,
    home: Path,
    *,
    role: str,
    env: Mapping[str, str] | None = None,
    trust_workspace: bool = False,
    skills: tuple[Path, ...] | None = None,
) -> HarnessConfig:
    """Run the harness's CLI from PATH, with its workspace and state under home."""
    command = load_harness(harness).command
    if command is None:
        raise ValueError(f"harness {harness!r} names no CLI; build a HarnessConfig")
    home = home.resolve()
    return HarnessConfig(
        executable=_on_path(command),
        shim=_installed_shim(),
        role=role,
        workspace=home / "work",
        state_dir=home / "state",
        env=dict(env or {}),
        trust_workspace=trust_workspace,
        skills=skills,
    )


def _on_path(command: str) -> Path:
    found = shutil.which(command)
    if found is None:
        raise FileNotFoundError(f"{command} is not on PATH")
    return Path(found).resolve()


def _installed_shim() -> Path:
    shim = Path(sysconfig.get_path("scripts")) / SHIM_COMMAND
    if not shim.is_file():
        raise FileNotFoundError(
            f"{SHIM_COMMAND} is missing; install agent-mesh-kit[mcp]"
        )
    return shim


def prepare(
    contract: SpawnContract,
    harness: str | Harness,
    config: HarnessConfig,
    options: Mapping[str, object] | None,
    view: Path | None,
    on_turn: Observer | None,
    actions: frozenset[Action] = frozenset(),
    authority: str = "",
    fresh: bool = False,
    *,
    ask_timeout: float = Budget().timeout,
) -> HarnessSpec:
    if isinstance(harness, str):
        provider = load_harness(harness).model_validate(dict(options or {}))
    else:
        if options is not None:
            raise ValueError("options already supplied")
        provider = harness
    provider = type(provider).model_validate_json(provider.model_dump_json())
    _validate_telemetry(config, provider)
    if not config.role.strip():
        raise ValueError("role required")
    return HarnessSpec(
        contract,
        replace(config, env=dict(config.env)),
        provider,
        view,
        actions,
        on_turn,
        authority,
        fresh,
        ask_timeout=ask_timeout,
    )


def _validate_telemetry(config: HarnessConfig, provider: Harness) -> None:
    if config.agent_telemetry_endpoint is None:
        return
    url = urlsplit(config.agent_telemetry_endpoint)
    if (
        url.scheme not in ("http", "https")
        or not url.hostname
        or url.username is not None
        or url.query
        or url.fragment
    ):
        raise ValueError("agent telemetry needs a credential-free HTTP endpoint")
    if config.native_approvals or not isinstance(provider, (ClaudeCode, Codex)):
        raise ValueError("unsupported agent telemetry endpoint for this harness")
    require_separate_receiver(url)


def _validate_executables(spec: HarnessSpec) -> None:
    config = spec.config
    if config.native_approvals and (
        not spec.gate or not spec.report or not isinstance(spec.provider, Codex)
    ):
        raise ValueError("native approvals require a Codex team with an owner relay")
    for binary in (config.executable, config.shim):
        if (
            not binary.is_absolute()
            or not binary.is_file()
            or not os.access(binary, os.X_OK)
        ):
            raise ValueError("absolute executable required")


def _environment(spec: HarnessSpec) -> dict[str, str]:
    config = spec.config
    home = config.state_dir / "home"
    for directory in (config.workspace, config.state_dir, home):
        if not directory.is_absolute():
            raise ValueError("absolute directory required")
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not os.access(directory, os.W_OK | os.X_OK):
            raise ValueError("directory must be writable")
    env = dict(config.env)
    for key, path in {
        "HOME": home,
        **{key: home / folder for key, folder in spec.provider.profile_dirs},
    }.items():
        path.mkdir(mode=0o700, exist_ok=True)
        if env.setdefault(key, str(path)) != str(path):
            raise ValueError("use the dedicated harness profile")
    return env


def _signature(spec: HarnessSpec, settings: str, catalog: dict[Op, list[str]]) -> str:
    cls = type(spec.provider)
    config = spec.config
    signature = (
        cls.__module__,
        cls.__qualname__,
        settings,
        config.role,
        str(config.executable),
        str(config.workspace),
        config.trust_workspace,
        repr(spec.contract),
        sorted(spec.actions),
        spec.authority,
    )
    if catalog:
        signature += (catalog,)
    if spec.approvals:
        signature += (APPROVAL_TOOL, config.native_approvals)
    return sha256(json.dumps(signature).encode()).hexdigest()


def _launch(
    spec: HarnessSpec,
    socket: Path,
    directory: Path,
    env: dict[str, str],
    catalog: dict[Op, list[str]],
) -> Launch:
    config = spec.config
    shim = [
        str(config.shim),
        SOCKET_OPTION,
        str(socket),
        WAKE_OPTION,
        ASK_TIMEOUT_OPTION,
        str(spec.ask_timeout),
    ]
    tools = [SEND_TOOL, ASK_TOOL]
    if catalog:
        tools.extend(catalog)
        shim.extend((STATE_OPTION, json.dumps(catalog)))
    if spec.approvals:
        shim.append(APPROVAL_OPTION)
        tools.append(APPROVAL_TOOL)
    if spec.view:
        shim.extend((VIEW_OPTION, str(spec.view)))
        tools.extend((PARTICIPANTS, DESTINATIONS))
    for action in sorted(spec.actions):
        shim.extend((MANAGE_OPTION, action))
        tools.append(action)
    return Launch(
        spec.contract.name,
        config.role,
        config.executable,
        config.workspace,
        directory,
        env,
        tuple(shim),
        tuple(tools),
        trust_workspace=config.trust_workspace,
        agent_telemetry_endpoint=config.agent_telemetry_endpoint,
        skills=bool(config.skills),
    )


def install_skills(
    provider: Harness, home: Path, workspace: Path, skills: Sequence[Path]
) -> None:
    """Copy declared skills into the CLI discovery path and clear leftovers."""
    primary, extras = _discovery(provider, home, workspace)
    _replace_skills(primary, skills)
    for directory in extras:
        if directory.resolve() == primary.resolve():
            continue
        _replace_skills(directory, ())
    if isinstance(provider, ClaudeCode):
        _isolate_claude_project(workspace)


def _discovery(
    provider: Harness, home: Path, workspace: Path
) -> tuple[Path, tuple[Path, ...]]:
    if isinstance(provider, Codex):
        return home / ".agents" / "skills", (
            workspace / ".agents" / "skills",
            workspace / ".codex" / "skills",
            home / ".codex" / "skills",
        )
    if isinstance(provider, ClaudeCode):
        return home / ".claude" / "skills", (workspace / ".claude" / "skills",)
    if isinstance(provider, Cursor):
        return workspace / ".cursor" / "skills", (
            workspace / ".agents" / "skills",
            workspace / ".claude" / "skills",
            workspace / ".codex" / "skills",
            workspace / ".grok" / "skills",
            home / ".cursor" / "skills",
            home / ".agents" / "skills",
            home / ".claude" / "skills",
            home / ".codex" / "skills",
            home / ".grok" / "skills",
            home / ".cursor" / "skills-cursor",
        )
    raise ValueError(f"harness {type(provider).__name__} has no skill discovery paths")


def _replace_skills(destination: Path, skills: Sequence[Path]) -> None:
    if destination.exists():
        shutil.rmtree(destination)
    destination.mkdir(mode=0o700, parents=True)
    for skill in skills:
        shutil.copytree(skill, destination / skill.name)


def _isolate_claude_project(workspace: Path) -> None:
    git = shutil.which("git")
    if git is None:
        raise FileNotFoundError("git is not on PATH")
    env = {
        key: value for key, value in os.environ.items() if not key.startswith("GIT_")
    }
    workspace = workspace.resolve()
    toplevel = subprocess.run(
        [git, "rev-parse", "--show-toplevel"],
        cwd=workspace,
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    if (
        toplevel.returncode == 0
        and Path(toplevel.stdout.strip()).resolve() == workspace
    ):
        return
    subprocess.run(
        [git, "init"],
        cwd=workspace,
        check=True,
        capture_output=True,
        env=env,
    )


def local_builder(spec: HarnessSpec) -> LocalFactory:
    _validate_executables(spec)
    config = spec.config
    env = _environment(spec)
    if config.skills is not None:
        install_skills(
            spec.provider, Path(env["HOME"]), config.workspace, config.skills
        )
    cls = type(spec.provider)
    settings = spec.provider.model_dump_json()
    catalog = state_tools(spec.contract.state)
    digest = _signature(spec, settings, catalog)
    restored = asyncio.Event()

    @asynccontextmanager
    async def start(socket: Path) -> AsyncGenerator[StartedRuntime]:
        with TemporaryDirectory(dir=config.state_dir) as directory:
            launch = _launch(spec, socket, Path(directory), env, catalog)
            async with cls.model_validate_json(settings).bind(launch) as command:
                runner = Runner(
                    launch,
                    command,
                    config.state_dir,
                    digest,
                    spec.on_turn,
                    gate=spec.gate,
                    report=spec.report,
                    fresh=spec.fresh and not restored.is_set(),
                )
                restored.set()
                async with _running(runner) as runtime:
                    yield runtime

    return start


@asynccontextmanager
async def _running(runner: Runner) -> AsyncGenerator[StartedRuntime]:
    runtime = Lifecycle(runner.turn)
    await runtime.start()
    try:
        yield StartedRuntime(runtime, context_lost=runner.context_lost)
    finally:
        await runtime.stop()
