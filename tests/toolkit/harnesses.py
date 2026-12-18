"""Create isolated CLI launches for a single test."""

from __future__ import annotations

import sys
from pathlib import Path
from uuid import UUID

from agentmesh.spawner import HarnessConfig
from tests.toolkit.mcpprocess import shim_parameters


class Harnesses:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.binary = root / "vendor"
        self.binary.write_text(
            f"#!{sys.executable} -I\n"
            + Path(__file__).with_name("vendor.py").read_text()
        )
        self.binary.chmod(0o700)
        self.shim = Path(shim_parameters(root).command)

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
