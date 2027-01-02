"""Create isolated CLI launches for a single test."""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path
from uuid import UUID

from tachles.spawner import HarnessConfig, Launch
from tachles.spawner.declare import RESULT_APPENDIX
from tests.toolkit.mcpprocess import shim_parameters


async def wait_for_ask_error(workspace: Path) -> str:
    """Read the scripted CLI's completed ask error."""
    marker = workspace / "ask-error"
    while not marker.exists() or not (detail := marker.read_text()):
        await asyncio.sleep(0)
    return detail


def cli_launch(root: Path) -> Launch:
    return Launch("worker", "role", root, root, root, {}, ("shim",), ("send_message",))


class Harnesses:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.binary = root / "vendor"
        # Pass the prompt marker once so each scripted CLI avoids importing tachles.
        self.binary.write_text(
            f"#!{sys.executable} -I\n"
            + Path(__file__).with_name("vendor.py").read_text()
            + f"\nrun({RESULT_APPENDIX!r})\n"
        )
        self.binary.chmod(0o700)
        self.shim = Path(shim_parameters(root).command)

    def path_with(self, **commands: Path) -> str:
        """Return a PATH that finds each named command at its executable first."""
        directory = self.root / "bin"
        directory.mkdir(exist_ok=True)
        for name, executable in commands.items():
            (directory / name).symlink_to(executable)
        return os.pathsep.join((str(directory), os.environ["PATH"]))

    def config(self, key: str | UUID) -> HarnessConfig:
        root = self.root / str(key)
        return HarnessConfig(
            role=str(key),
            executable=self.binary,
            shim=self.shim,
            env={},
            workspace=root / "work",
            state_dir=root / "state",
        )
