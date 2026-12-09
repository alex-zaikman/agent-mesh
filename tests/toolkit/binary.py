"""The pinned `nats-server`: its version, checksums, install path, and installer.

The one place that names the server the tests run against. Updating it is
one change here: the version and its four checksums. Run this module to
install it.
"""

from __future__ import annotations

import hashlib
import io
import logging
import os
import platform
import stat
import tarfile
import tempfile
import urllib.request
from pathlib import Path

from tests.paths import TOOLS_DIR

logger = logging.getLogger(__name__)

VERSION = "2.15.3"
BINARY_NAME = "nats-server"
NATS_SERVER = TOOLS_DIR / f"{BINARY_NAME}-v{VERSION}" / BINARY_NAME

RELEASES = "https://github.com/nats-io/nats-server/releases/download"
DOWNLOAD_TIMEOUT_SECONDS = 60

# SHA-256 of each release archive, agreed in this repository rather than read
# from the release, so a replaced archive is refused.
CHECKSUMS = {
    "darwin-arm64": "a7e25e32247024449e32dcb7129ff416dca3a2cd569fe3c205603ecf8fe5f810",
    "darwin-amd64": "d274cfb9d6e26ffbb04007bfe744d46a8b4f4e5d218741f8ee89aa687c658bc1",
    "linux-arm64": "4a2088b3ec7103bf79d6484f55e80ab5d10204811d9ae6f7a33e8544d98dd45d",
    "linux-amd64": "32e18c1e78d7ef4f86e483070eef3abb2647c3d4d67e29668077c7ad81da0797",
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


def packed(binary: bytes) -> bytes:
    """Return an archive laid out like this platform's release, holding `binary`."""
    folder = archive_name(this_target()).removesuffix(".tar.gz")
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        member = tarfile.TarInfo(f"{folder}/{BINARY_NAME}")
        member.size = len(binary)
        member.mode = 0o755
        archive.addfile(member, io.BytesIO(binary))
    return buffer.getvalue()


def unpack(archive: bytes, checksum: str, destination: Path) -> None:
    """Verify `archive` against `checksum`, then write its binary to `destination`."""
    actual = hashlib.sha256(archive).hexdigest()
    if actual != checksum:
        raise ValueError(f"archive checksum {actual} is not the pinned {checksum}")
    binary = _binary_in(archive)
    destination.parent.mkdir(parents=True, exist_ok=True)
    # Written beside the destination, then renamed: never a partial binary.
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as file:
        file.write(binary)
    partial = Path(file.name)
    partial.chmod(partial.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    os.replace(partial, destination)


def install() -> None:
    """Download, verify, and install the pinned binary, unless it is there."""
    if NATS_SERVER.is_file():
        return
    target = this_target()
    url = f"{RELEASES}/v{VERSION}/{archive_name(target)}"
    logger.info("downloading %s", url)
    with urllib.request.urlopen(url, timeout=DOWNLOAD_TIMEOUT_SECONDS) as response:
        archive = response.read()
    unpack(archive, CHECKSUMS[target], NATS_SERVER)
    logger.info("installed %s", NATS_SERVER)


def _binary_in(archive: bytes) -> bytes:
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as contents:
        for member in contents.getmembers():
            binary = contents.extractfile(member)
            if binary is not None and Path(member.name).name == BINARY_NAME:
                return binary.read()
    raise ValueError(f"the archive holds no {BINARY_NAME}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    install()
