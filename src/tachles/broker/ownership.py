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
ISSUED = ".mesh.issued"
RETIRED = ".mesh.retired"
ACTIVE = ".mesh.active"
_UUID_BYTES = 16


def initialize_identity(directory: Path) -> UUID:
    """Only trusted setup may create a fresh broker directory."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    return issue_identity(directory)


def issue_identity(directory: Path) -> UUID:
    """Mint a generation. A previously issued identity is never reused."""
    identity = directory / IDENTITY
    if identity.exists():
        _drop_retired_activation(directory, mesh_identity(directory))
        raise ServerStartError("mesh identity already issued")
    issued = _uuids(directory / ISSUED)
    retired = _uuids(directory / RETIRED)
    if issued and issued[-1] not in retired:
        mesh = issued[-1]
        _write(identity, mesh.bytes)
        _drop_retired_activation(directory, mesh)
        return mesh
    mesh = uuid4()
    while mesh in issued:
        mesh = uuid4()
    _append(directory / ISSUED, mesh.bytes)
    _write(identity, mesh.bytes)
    # Replacement starts inactive even if a retired generation left its marker.
    _drop_retired_activation(directory, mesh)
    return mesh


def retire_identity(directory: Path) -> UUID:
    """Retire the current generation so it cannot become current again."""
    issued = _uuids(directory / ISSUED)
    if not issued:
        raise ServerStartError("missing or invalid mesh identity")
    mesh = issued[-1]
    retired = _uuids(directory / RETIRED)
    identity = directory / IDENTITY
    if identity.exists():
        if _read_uuid(identity) != mesh:
            raise ServerStartError("retired mesh identity")
    elif mesh not in retired:
        raise ServerStartError("missing or invalid mesh identity")
    if mesh not in retired:
        _append(directory / RETIRED, mesh.bytes)
    identity.unlink(missing_ok=True)
    (directory / ACTIVE).unlink(missing_ok=True)
    return mesh


def activate_generation(directory: Path) -> UUID:
    """Record that this generation's stream and marker are in place."""
    mesh = mesh_identity(directory)
    path = directory / ACTIVE
    if path.exists():
        if _read_uuid(path) != mesh:
            raise ServerStartError("mesh generation is not active")
        return mesh
    _write(path, mesh.bytes)
    return mesh


def mesh_identity(directory: Path) -> UUID:
    """Read before starting a broker, even when the directory is missing."""
    mesh = _read_uuid(directory / IDENTITY)
    issued = _uuids(directory / ISSUED)
    if not issued or mesh != issued[-1] or mesh in _uuids(directory / RETIRED):
        raise ServerStartError("retired mesh identity")
    return mesh


def active_identity(directory: Path) -> UUID:
    """Load the generation that reopening is allowed to use."""
    mesh = mesh_identity(directory)
    if _read_uuid(directory / ACTIVE) != mesh:
        raise ServerStartError("mesh generation is not active")
    return mesh


def _drop_retired_activation(directory: Path, mesh: UUID) -> None:
    path = directory / ACTIVE
    if path.exists() and _read_uuid(path) != mesh:
        path.unlink()


def _uuids(path: Path) -> list[UUID]:
    if not path.exists():
        return []
    try:
        data = path.read_bytes()
    except OSError as error:
        raise ServerStartError("missing or invalid mesh identity") from error
    if len(data) % _UUID_BYTES:
        raise ServerStartError("missing or invalid mesh identity")
    return [
        UUID(bytes=data[offset : offset + _UUID_BYTES])
        for offset in range(0, len(data), _UUID_BYTES)
    ]


def _read_uuid(path: Path) -> UUID:
    try:
        return UUID(bytes=path.read_bytes())
    except (OSError, ValueError) as error:
        raise ServerStartError("missing or invalid mesh identity") from error


def _write(path: Path, data: bytes) -> None:
    with path.open("xb") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())


def _append(path: Path, data: bytes) -> None:
    with path.open("ab") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())
