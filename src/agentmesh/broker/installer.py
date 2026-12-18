"""Explicit provisioning of the verified local broker."""

from __future__ import annotations

import hashlib
import io
import os
import platform
import stat
import subprocess
import sys
import tarfile
import tempfile
from dataclasses import dataclass
from pathlib import Path
from urllib.request import urlopen

VERSION = "2.15.3"
BINARY_NAME = "nats-server"


RELEASES = "https://github.com/nats-io/nats-server/releases/download"
DOWNLOAD_TIMEOUT_SECONDS = 60


# SHA-256 of each release archive, agreed in this repository rather than read
# from the release, so a replaced archive is refused.
@dataclass(frozen=True)
class Checksums:
    archive: str
    binary: str


CHECKSUMS = {
    "darwin-arm64": Checksums(
        "a7e25e32247024449e32dcb7129ff416dca3a2cd569fe3c205603ecf8fe5f810",
        "fc0dc14eec7cda4ebeb63cdef0c9451647a9fb3cd19bf01e08b7b7017b85402c",
    ),
    "darwin-amd64": Checksums(
        "d274cfb9d6e26ffbb04007bfe744d46a8b4f4e5d218741f8ee89aa687c658bc1",
        "9df2bb99a513b18c895b8a1cab7f34d31f15ec31936dbe4b939d63f8d10f1892",
    ),
    "linux-arm64": Checksums(
        "4a2088b3ec7103bf79d6484f55e80ab5d10204811d9ae6f7a33e8544d98dd45d",
        "164cd17d29ed9ec762140c7389bc7d5e0d5bde04da1bad880fc276311c1dcc0b",
    ),
    "linux-amd64": Checksums(
        "32e18c1e78d7ef4f86e483070eef3abb2647c3d4d67e29668077c7ad81da0797",
        "c1a56aca1f0210120dd816a345a7da7561ad0adee9bcac59e1be5d7d111031f2",
    ),
}

MACHINES = {"arm64": "arm64", "aarch64": "arm64", "x86_64": "amd64", "amd64": "amd64"}


def archive_name(target: str) -> str:
    """Return the release archive's file name for a target such as `linux-arm64`."""
    return f"{BINARY_NAME}-v{VERSION}-{target}.tar.gz"


def this_target() -> str:
    """Return this machine's target, such as `darwin-arm64`."""
    target = f"{platform.system().lower()}-{MACHINES.get(platform.machine().lower())}"
    if target not in CHECKSUMS:
        raise RuntimeError(f"no pinned {BINARY_NAME} for this platform ({target})")
    return target


MAX_ARCHIVE = 16 * 1024 * 1024


def managed_path() -> Path:
    return (
        Path.home() / ".local/share/agent-mesh" / VERSION / this_target() / BINARY_NAME
    )


def verified(path: Path, expected: str) -> bool:
    try:
        mode = path.lstat().st_mode
        if not stat.S_ISREG(mode) or not os.access(path, os.X_OK):
            return False
        with open(path, "rb", opener=_no_follow) as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest() == expected
    except FileNotFoundError:
        return False


def _no_follow(path: str, flags: int) -> int:
    return os.open(path, flags | os.O_NOFOLLOW)


def ready_server() -> Path:
    path = managed_path()
    if not verified(path, CHECKSUMS[this_target()].binary):
        raise RuntimeError(f"missing or damaged {path}. Run 'agent-mesh setup'")
    return path


def unpack(archive: bytes, checksums: Checksums, destination: Path) -> None:
    """Publish only fully verified bytes, even with concurrent installers."""
    if hashlib.sha256(archive).hexdigest() != checksums.archive:
        raise ValueError("archive checksum mismatch")
    folder = archive_name(this_target()).removesuffix(".tar.gz")
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as contents:
        matches = [m for m in contents if m.name == f"{folder}/{BINARY_NAME}"]
        if len(matches) != 1 or not matches[0].isreg():
            raise ValueError(f"expected one regular {BINARY_NAME}")
        stream = contents.extractfile(matches[0])
        if stream is None:
            raise ValueError(f"cannot read {BINARY_NAME} from archive")
        binary = stream.read()
    if hashlib.sha256(binary).hexdigest() != checksums.binary:
        raise ValueError("binary checksum mismatch")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        dir=destination.parent, delete_on_close=False
    ) as file:
        file.write(binary)
        file.flush()
        os.fchmod(file.fileno(), 0o700)
        file.close()
        os.replace(file.name, destination)


def install(destination: Path, *, releases: str = RELEASES) -> None:
    target = this_target()
    checksums = CHECKSUMS[target]
    if verified(destination, checksums.binary):
        return
    url = f"{releases}/v{VERSION}/{archive_name(target)}"
    # A socket timeout alone cannot bound a slow trickle or DNS lookup.
    result = subprocess.run(
        [sys.executable, "-I", "-m", __name__, url],
        capture_output=True,
        check=False,
        timeout=DOWNLOAD_TIMEOUT_SECONDS,
    )
    if result.returncode:
        raise RuntimeError(f"download failed for {url}. Check network access")
    unpack(result.stdout, checksums, destination)


if __name__ == "__main__":
    with urlopen(sys.argv[1], timeout=DOWNLOAD_TIMEOUT_SECONDS) as response:
        data = response.read(MAX_ARCHIVE + 1)
    if len(data) > MAX_ARCHIVE:
        raise ValueError("archive too large")
    sys.stdout.buffer.write(data)
