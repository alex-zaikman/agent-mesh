"""Run a shipped example with the pinned local broker."""

from __future__ import annotations

import os
import subprocess
import sys

from tests.paths import REPO_ROOT
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned

_DIRECTORY_MAIN = "main.py"


def example_command(filename: str, *arguments: str) -> list[str]:
    """Build the argv for a shipped example, adding the broker only when needed."""
    script = REPO_ROOT / "examples" / filename
    command = [sys.executable, str(script)]
    if script.name != _DIRECTORY_MAIN:
        command.append(str(pinned().executable))
    command.extend(arguments)
    return command


def run_example_result(
    filename: str,
    *arguments: str,
    env: dict[str, str] | None = None,
    timeout: float = HUNG_TEST_GUARD,
) -> subprocess.CompletedProcess[str]:
    """Run a shipped example and return the completed process, including stderr."""
    return subprocess.run(
        example_command(filename, *arguments),
        capture_output=True,
        text=True,
        check=True,
        env=os.environ | (env or {}),
        timeout=timeout,
    )


def run_example(
    filename: str,
    *arguments: str,
    env: dict[str, str] | None = None,
    timeout: float = HUNG_TEST_GUARD,
) -> str:
    return run_example_result(filename, *arguments, env=env, timeout=timeout).stdout
