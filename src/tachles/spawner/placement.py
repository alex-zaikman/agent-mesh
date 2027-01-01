"""Choose whether a declared Team runs locally or in a local MicroVM."""

from __future__ import annotations

import json
import shutil
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from tachles.contract.conversation import Budget
from tachles.contract.relay import (
    ANTHROPIC_LOOPBACK_PORT,
    GUEST_PYTHON,
    OPENAI_LOOPBACK_PORT,
    SOCKET_ENV,
)
from tachles.contract.team import ASK_TIMEOUT_OPTION, SOCKET_OPTION, WAKE_OPTION
from tachles.runtimes.harness.api import Launch, load_harness
from tachles.runtimes.harness.codex import MESH_SERVER, Codex
from tachles.runtimes.vfkit import HARNESS_MEMORY, check_host
from tachles.spawner.harness import install_skills
from tachles.spawner.microvm import MicroVM

GUEST_CLI = {
    "codex": Path("/usr/local/bin/codex"),
    "claude": Path("/usr/local/bin/claude"),
}
GUEST_SHIM = "/bin/tachles-mcp"
GUEST_WORK = Path("/work")
HARNESS_ARGV = (GUEST_PYTHON, "-I", "-m", "tachles.bridge.harness")
DISK = "64M"
BUILDER = "tachles-m19-builder"


@dataclass(frozen=True)
class Local:
    """Run declared members as local processes."""


@dataclass(frozen=True)
class MicroVMPlacement:
    """Run Codex and Claude members in a local MicroVM."""

    def validate(self) -> None:
        check_host()
        root = assets_dir()
        for name in ("vfkit", "kernel", "harness-initrd"):
            path = root / name
            if not path.is_file() or not path.stat().st_size:
                raise FileNotFoundError(f"missing VM asset {name}")
        if shutil.which("docker") is None:
            raise FileNotFoundError("docker is not on PATH")

    async def prepare(
        self,
        member: str,
        harness: str,
        store: Path,
        role: str,
        skills: tuple[Path, ...],
        keys: Mapping[str, str],
    ) -> MicroVM:
        image = await prepare_member(member, harness, store, role, skills)
        root = assets_dir()
        return MicroVM(
            state=store / f"{member}-vm",
            workspace=image,
            vfkit=root / "vfkit",
            kernel=root / "kernel",
            initrd=root / "harness-initrd",
            argv=HARNESS_ARGV,
            keys=keys,
            memory=HARNESS_MEMORY,
            provider=True,
        )


def microvm() -> MicroVMPlacement:
    return MicroVMPlacement()


def assets_dir() -> Path:
    return Path.cwd() / ".tools" / "m19"


async def prepare_member(
    member: str,
    harness: str,
    store: Path,
    role: str,
    skills: tuple[Path, ...],
) -> Path:
    home = store / member
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    staging = home / "input"
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(mode=0o700)
    provider = load_harness(harness)()
    install_skills(provider, staging, staging, skills)
    config_dir = staging / "launch"
    config_dir.mkdir(mode=0o700)
    launch = Launch(
        member,
        role,
        GUEST_CLI[harness],
        staging,
        config_dir,
        _guest_env(harness),
        (
            GUEST_SHIM,
            SOCKET_OPTION,
            "/run/mesh/bridge",
            WAKE_OPTION,
            ASK_TIMEOUT_OPTION,
            str(Budget().timeout),
        ),
        ("send_message", "ask"),
        skills=bool(skills),
    )
    async with provider.bind(launch) as command:
        argv = [str(launch.executable), *command.arguments(None)]
    if isinstance(provider, Codex):
        argv[-1:-1] = [
            "-c",
            # Codex appends /responses to this URL and does not add /v1 itself.
            f"openai_base_url=http://127.0.0.1:{OPENAI_LOOPBACK_PORT}/v1",
            "-c",
            # Codex starts MCP servers with a reduced environment.
            f"{MESH_SERVER}.env_vars={json.dumps([SOCKET_ENV])}",
        ]
    argv = [_guest_path(staging, argument) for argument in argv]
    (staging / "launch.json").write_text(
        json.dumps({"harness": harness, "argv": argv, "env": dict(launch.env)})
    )
    image = home / "input.img"
    _image(staging, image)
    return image


def _guest_env(harness: str) -> dict[str, str]:
    if harness == "codex":
        return {}
    return {
        "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{ANTHROPIC_LOOPBACK_PORT}",
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
    }


def _guest_path(staging: Path, argument: str) -> str:
    prefix = str(staging)
    if argument == prefix or argument.startswith(prefix + "/"):
        return str(GUEST_WORK) + argument[len(prefix) :]
    return argument


def _image(source: Path, output: Path) -> None:
    stage = output.parent / "stage"
    if stage.exists():
        shutil.rmtree(stage)
    stage.mkdir()
    shutil.copytree(source, stage / "input")
    try:
        subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--network",
                "none",
                "--volume",
                f"{stage}:/stage",
                "--entrypoint",
                "mkfs.ext4",
                BUILDER,
                "-q",
                "-d",
                "/stage/input",
                "-F",
                "/stage/input.img",
                DISK,
            ],
            check=True,
        )
    except subprocess.CalledProcessError as error:
        raise RuntimeError("docker could not build the member disk") from error
    shutil.move(stage / "input.img", output)
    shutil.rmtree(stage)
