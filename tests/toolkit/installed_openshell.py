"""Run the full gateway qualification from a wheel in a clean environment."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

from tests.paths import REPO_ROOT
from tests.toolkit.release import artifacts, consumer


def qualify(directory: Path) -> None:
    wheel, _ = artifacts(directory)
    with consumer("3.14.10") as host:
        host.install(f"{wheel}[openshell]")
        host.verify(wheel)
        host.install("pytest")
        host.stage_tests()
        example = Path("examples/profiled_turn.py")
        (host.root / example.parent).mkdir()
        shutil.copy2(REPO_ROOT / example, host.root / example)
        source = host.probe(
            "import tachles, pathlib; print(pathlib.Path(tachles.__file__).parent)"
        ).strip()
        env = {
            k: v
            for k, v in os.environ.items()
            if k not in {"VIRTUAL_ENV", "PYTHONPATH", "PYTHONHOME"}
        }
        subprocess.run(
            [host.scripts / "python", "-m", "tests.toolkit.qualification"],
            cwd=host.root,
            check=True,
            env=dict(
                env,
                TACHLES_GUEST_SOURCE=source,
                TACHLES_IMAGE_BUILD_DIR=str(REPO_ROOT),
            ),
        )


if __name__ == "__main__":
    qualify(Path(sys.argv[1]).resolve())
