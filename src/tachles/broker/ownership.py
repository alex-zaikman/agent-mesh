"""Keep a retained JetStream directory exclusive through broker exit."""

from __future__ import annotations

import os
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from uuid import UUID, uuid4

from tachles.broker.errors import ServerStartError


@dataclass
class Ownership:
    fd: int
    owner: Path

    def record(self, pid: int) -> None:
        with self.owner.open("w") as out:
            out.write(str(pid))
            out.flush()
            os.fsync(out.fileno())

    def check(self) -> None:
        if not self.owner.exists():
            return
        previous = self.owner.read_text()
        if previous.isdecimal() and 0 < int(previous) < 2**31:
            try:
                os.kill(int(previous), 0)
            except ProcessLookupError:
                return
        raise ServerStartError("prior broker exit unconfirmed")


@contextmanager
def ownership(
    directory: Path | None, *, mesh: bool, managed: bool
) -> Generator[Ownership | None]:
    if directory is None:
        yield None
        return
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (directory / ".mesh.lock").open("a") as lock:
        try:
            flock(lock, LOCK_EX | LOCK_NB)
        except BlockingIOError:
            raise ServerStartError("JetStream directory busy") from None
        owner = Ownership(lock.fileno(), directory / ".mesh.owner")
        owner.check()
        _check_marker(directory / ".mesh.state", mesh=mesh, managed=managed)
        owner.record(0)
        yield owner


def _check_marker(marker: Path, *, mesh: bool, managed: bool) -> None:
    if marker.exists():
        if not mesh or marker.read_bytes() != b"1":
            raise ServerStartError("state store requires authenticated mesh")
        return
    if managed:
        with marker.open("xb") as out:
            out.write(b"1")
            out.flush()
            os.fsync(out.fileno())


IDENTITY = ".mesh.identity"


def initialize_identity(directory: Path) -> UUID:
    """Only trusted setup may create a fresh broker directory."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    mesh = uuid4()
    with (directory / IDENTITY).open("xb") as out:
        out.write(mesh.bytes)
        out.flush()
        os.fsync(out.fileno())
    return mesh


def mesh_identity(directory: Path) -> UUID:
    """Read before starting a broker, even when the directory is missing."""
    try:
        return UUID(bytes=(directory / IDENTITY).read_bytes())
    except (OSError, ValueError) as error:
        raise ServerStartError("missing or invalid mesh identity") from error
