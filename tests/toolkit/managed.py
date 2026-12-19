"""Install the pinned broker where `ready_server()` looks, under a temporary HOME."""

from __future__ import annotations

import os
import shutil
from collections.abc import Iterator
from pathlib import Path

import pytest

from agentmesh.broker.installer import managed_path
from tests.toolkit.binary import NATS_SERVER


@pytest.fixture
def managed_broker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Point HOME at this test and place the pinned broker on the managed path."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    destination = managed_path()
    destination.parent.mkdir(parents=True)
    shutil.copy2(NATS_SERVER, destination)
    os.chmod(destination, 0o700)
    yield destination
