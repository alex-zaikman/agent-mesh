"""Prepare pinned local tools and copy only regular files from trusted inputs."""

import shutil
import sys
import urllib.request
from pathlib import Path

from agentmesh.runtimes.vfkit import DIGEST, VERSION, digest, verify
from tests.paths import TOOLS_DIR

ASSETS = TOOLS_DIR / "m19"
KERNEL = "https://deb.debian.org/debian-security/pool/updates/main/l/linux-signed-arm64/linux-image-6.12.121+deb13-arm64_6.12.121-1_arm64.deb"
KERNEL_HASH = "0a459160b77f8ebb1dcc8ad9491fa1c1b9e04907dcfa568f6254c63e168fc645"


def fetch(url: str, target: Path, checksum: str) -> None:
    if target.exists() and digest(target) == checksum:
        return
    partial = target.with_suffix(".part")
    with (
        urllib.request.urlopen(url, timeout=120) as response,
        partial.open("wb") as output,
    ):
        shutil.copyfileobj(response, output)
    if digest(partial) != checksum:
        raise ValueError(f"incorrect checksum for {target.name}")
    partial.replace(target)


def prepare() -> None:
    context = ASSETS / "context"
    context.mkdir(parents=True, exist_ok=True)
    binary = ASSETS / "vfkit"
    fetch(
        f"https://github.com/crc-org/vfkit/releases/download/v{VERSION}/vfkit",
        binary,
        DIGEST,
    )
    binary.chmod(0o700)
    verify(binary)
    fetch(KERNEL, context / "kernel.deb", KERNEL_HASH)
    shutil.copyfile("/etc/ssl/cert.pem", context / "ca.pem")


def stage(source: Path, target: Path) -> None:
    if (
        source.is_symlink()
        or not source.is_dir()
        or target.resolve().is_relative_to(source.resolve())
    ):
        raise ValueError("expected a separate trusted input directory")
    target.mkdir()
    for path in source.iterdir():
        if (
            path.is_symlink()
            or path.name.startswith(".")
            or path.name in {"allocations.sqlite", "allocations.lock", "credentials"}
            or path.suffix in {".key", ".pem", ".exit"}
        ):
            raise ValueError(f"private or linked input {path.name}")
        dest = target / path.name
        if path.is_dir():
            stage(path, dest)
        elif path.is_file() and path.stat().st_nlink == 1:
            shutil.copyfile(path, dest)
            dest.chmod(0o755 if path.stat().st_mode & 0o111 else 0o644)
        else:
            raise ValueError(f"special or linked input {path.name}")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        prepare()
    else:
        stage(Path(sys.argv[1]), Path(sys.argv[2]))
