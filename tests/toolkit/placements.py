"""Prepare MicroVM members on a host that builds no guest disk."""

from __future__ import annotations

import json
import os
from itertools import pairwise
from pathlib import Path

import pytest


@pytest.fixture
def failing_docker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Put a `docker` that always fails first on PATH."""
    docker = tmp_path / "bin" / "docker"
    docker.parent.mkdir()
    docker.write_text("#!/bin/sh\nexit 1\n")
    docker.chmod(0o755)
    monkeypatch.setenv(
        "PATH", f"{docker.parent}{os.pathsep}{os.environ.get('PATH', '')}"
    )


def codex_settings(store: Path, member: str) -> dict[str, str]:
    """Return the `-c key=value` settings recorded for the member's guest launch."""
    argv = json.loads((store / member / "input" / "launch.json").read_text())["argv"]
    pairs = (value for flag, value in pairwise(argv) if flag == "-c")
    return dict(pair.split("=", 1) for pair in pairs)
