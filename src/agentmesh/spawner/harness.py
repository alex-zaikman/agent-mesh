"""Resolve a trusted CLI launch into the existing runtime factory."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from agentmesh.contract.approval import APPROVAL_OPTION, APPROVAL_TOOL
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.storage import STATE_OPTION
from agentmesh.contract.storage import tools as state_tools
from agentmesh.contract.team import (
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
from agentmesh.runtimes.harness.codex import Codex
from agentmesh.runtimes.harness.native import Gate, Report
from agentmesh.runtimes.harness.runner import Observer, Runner
from agentmesh.runtimes.lifecycle import Lifecycle
from agentmesh.sidecar.generation import LocalFactory, RuntimeFactory, StartedRuntime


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


type RuntimeBuilder = Callable[[HarnessSpec], RuntimeFactory]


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
) -> HarnessSpec:
    if isinstance(harness, str):
        provider = load_harness(harness).model_validate(dict(options or {}))
    else:
        if options is not None:
            raise ValueError("options already supplied")
        provider = harness
    provider = type(provider).model_validate_json(provider.model_dump_json())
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
    )


def local_builder(spec: HarnessSpec) -> LocalFactory:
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
    cls = type(spec.provider)
    settings = spec.provider.model_dump_json()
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
    catalog = state_tools(spec.contract.state)
    if catalog:
        signature += (catalog,)
    if spec.approvals:
        signature += (APPROVAL_TOOL, config.native_approvals)
    digest = sha256(json.dumps(signature).encode()).hexdigest()

    restored = asyncio.Event()

    @asynccontextmanager
    async def start(socket: Path) -> AsyncGenerator[StartedRuntime]:
        shim = [str(config.shim), SOCKET_OPTION, str(socket), WAKE_OPTION]
        tools = [SEND_TOOL]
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
        with TemporaryDirectory(dir=config.state_dir) as directory:
            launch = Launch(
                spec.contract.name,
                config.role,
                config.executable,
                config.workspace,
                Path(directory),
                env,
                tuple(shim),
                tuple(tools),
                trust_workspace=config.trust_workspace,
            )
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
                runtime = Lifecycle(runner.turn)
                await runtime.start()
                try:
                    yield StartedRuntime(runtime, context_lost=runner.context_lost)
                finally:
                    await runtime.stop()

    return start
