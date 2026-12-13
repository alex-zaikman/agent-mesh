"""Run a shipped example with the pinned local broker."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned


def run_example(
    filename: str, *arguments: str, timeout: float = HUNG_TEST_GUARD
) -> str:
    script = Path(__file__).parents[2] / "examples" / filename
    result = subprocess.run(
        [sys.executable, str(script), str(pinned().executable), *arguments],
        capture_output=True,
        text=True,
        check=True,
        timeout=timeout,
    )
    return result.stdout
