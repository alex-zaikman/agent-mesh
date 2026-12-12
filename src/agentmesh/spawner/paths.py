"""Allocate a private Unix socket path for one launch."""

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory


@contextmanager
def socket_path() -> Generator[Path]:
    """Allocate a private path within the platform's Unix socket length limit."""
    with TemporaryDirectory(prefix="mesh-") as directory:
        yield Path(directory) / "sidecar.sock"
