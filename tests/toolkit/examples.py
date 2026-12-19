"""Run a shipped example with the pinned local broker."""

from __future__ import annotations

import os
import subprocess
import sys

from tests.paths import REPO_ROOT
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned

_DIRECTORY_MAIN = "main.py"


def run_example(
    filename: str,
    *arguments: str,
    env: dict[str, str] | None = None,
    timeout: float = HUNG_TEST_GUARD,
) -> str:
    script = REPO_ROOT / "examples" / filename
    command = [sys.executable, str(script)]
    if script.name != _DIRECTORY_MAIN:
        command.append(str(pinned().executable))
    command.extend(arguments)
    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        check=True,
        env=os.environ | (env or {}),
        timeout=timeout,
    )
    return result.stdout
