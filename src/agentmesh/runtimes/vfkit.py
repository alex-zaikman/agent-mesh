"""Verified vfkit assets and per-attempt launchd process groups on Apple silicon."""

from __future__ import annotations

import hashlib
import os
import platform
import plistlib
import shutil
import socket
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from agentmesh.contract.relay import PROVIDER_VSOCK_PORT, VSOCK_PORT
from agentmesh.runtimes.sandbox import SandboxError, UnresolvedAllocation
from agentmesh.runtimes.vm_owner import Outcome

SERVICE_NOT_FOUND = 113
VERSION = "0.6.4"
DIGEST = "0ed83fc8ca7aa708598835480dba1362406aa7cd1dab3b27464eb76327d9652d"
MEMORY = 1536
HARNESS_MEMORY = 3072


def digest(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def check_host() -> None:
    if platform.system() != "Darwin" or platform.machine() != "arm64":
        raise SandboxError("vfkit requires Apple silicon macOS")


def host_id() -> str:
    check_host()
    try:
        data = subprocess.check_output(
            ["/usr/sbin/ioreg", "-ard1", "-c", "IOPlatformExpertDevice"], timeout=5
        )
        devices = plistlib.loads(data)
    except (
        OSError,
        subprocess.SubprocessError,
        plistlib.InvalidFileException,
    ) as error:
        raise UnresolvedAllocation("cannot identify VM host") from error
    if len(devices) != 1 or not devices[0].get("IOPlatformUUID"):
        raise UnresolvedAllocation("unknown VM host")
    return f"vfkit:{devices[0]['IOPlatformUUID']}"


def verify(binary: Path) -> None:
    check_host()
    if digest(binary) != DIGEST or not os.access(binary, os.X_OK):
        raise SandboxError(f"expected executable vfkit {VERSION}")
    subprocess.run(
        ["/usr/bin/codesign", "--verify", "--strict", binary], check=True, timeout=10
    )


@dataclass(frozen=True)
class Assets:
    binary: Path
    kernel: Path
    initrd: Path
    image: Path
    memory: int = MEMORY
    provider: bool = False

    def stage(self, disk: Path) -> None:
        verify(self.binary)
        for path in (self.kernel, self.initrd, self.image):
            if not path.is_file() or not path.stat().st_size:
                raise SandboxError(f"missing VM asset {path.name}")
        with self.kernel.open("rb") as kernel:
            kernel.seek(56)
            if kernel.read(4) != b"ARM\x64":
                raise SandboxError("expected uncompressed ARM64 kernel")
        disk.parent.mkdir(mode=0o700)
        shutil.copyfile(self.image, disk)

    def command(
        self, disk: Path, endpoint: Path, provider: Path | None = None
    ) -> list[str]:
        paths = (disk, endpoint) if provider is None else (disk, endpoint, provider)
        if any(c in str(path) for path in paths for c in ',="\r\n'):
            raise SandboxError("invalid vfkit device path")
        command = [
            str(self.binary),
            "--cpus",
            "1",
            "--memory",
            str(self.memory),
            "--kernel",
            str(self.kernel),
            "--initrd",
            str(self.initrd),
            "--kernel-cmdline",
            "console=hvc0 panic=0",
            "--device",
            f"usb-mass-storage,path={disk},readonly",
            "--device",
            f"virtio-vsock,port={VSOCK_PORT},socketURL={endpoint}",
        ]
        if self.provider:
            if provider is None:
                raise SandboxError("missing provider socket")
            command.extend(
                (
                    "--device",
                    f"virtio-vsock,port={PROVIDER_VSOCK_PORT},socketURL={provider}",
                )
            )
        return command


def listen(path: Path) -> socket.socket:
    server = socket.socket(socket.AF_UNIX)
    try:
        server.bind(str(path))
        server.listen(1)
        server.setblocking(False)
        return server
    except BaseException:
        server.close()
        raise


@dataclass(frozen=True)
class Job:
    state: Path
    attempt: str

    @property
    def directory(self) -> Path:
        return self.state / self.attempt

    @property
    def sockets(self) -> Path:
        # Darwin limits sockaddr_un to 104 bytes regardless of the state path.
        return Path("/tmp") / self.label

    @property
    def guest(self) -> Path:
        return self.sockets / "guest"

    @property
    def provider(self) -> Path:
        return self.sockets / "provider"

    @property
    def control(self) -> Path:
        return self.sockets / "control"

    @property
    def disk(self) -> Path:
        return self.directory / "input.img"

    @property
    def plist(self) -> Path:
        return self.directory / "owner.plist"

    @property
    def receipt(self) -> Path:
        return self.state / f"{self.attempt}.exit"

    @property
    def label(self) -> str:
        return f"local.agentmesh.{self.attempt}"

    @property
    def domain(self) -> str:
        return f"gui/{os.getuid()}"

    @property
    def target(self) -> str:
        return f"{self.domain}/{self.label}"

    def outcome(self) -> Outcome:
        evidence = self.receipt.read_text()
        for outcome in Outcome:
            if outcome.receipt(self.attempt) == evidence:
                return outcome
        raise UnresolvedAllocation(self.attempt)

    def bootstrap(self, assets: Assets) -> None:
        owner = Path(__file__).with_name("vm_owner.py")
        args = [
            sys.executable,
            "-I",
            str(owner),
            str(self.control),
            str(self.receipt),
            self.attempt,
            *assets.command(
                self.disk, self.guest, self.provider if assets.provider else None
            ),
        ]
        self.plist.write_bytes(
            plistlib.dumps(
                {
                    "Label": self.label,
                    "RunAtLoad": True,
                    "ExitTimeOut": 2,
                    "ProgramArguments": args,
                }
            )
        )
        subprocess.run(
            ["/bin/launchctl", "bootstrap", self.domain, self.plist],
            check=True,
            timeout=10,
        )

    def unload(self) -> None:
        if not self.plist.exists():
            return
        result = subprocess.run(
            ["/bin/launchctl", "bootout", self.target],
            capture_output=True,
            check=False,
            timeout=10,
        )
        if result.returncode == 0:
            return
        # After an interrupted unload, launchctl may already have removed the job.
        probe = subprocess.run(
            ["/bin/launchctl", "print", self.target],
            capture_output=True,
            check=False,
            timeout=5,
        )
        if probe.returncode != SERVICE_NOT_FOUND:
            raise UnresolvedAllocation(self.attempt)

    def remove(self) -> None:
        if self.sockets.exists():
            if self.sockets.is_symlink() or self.sockets.stat().st_uid != os.getuid():
                raise UnresolvedAllocation(self.attempt)
            self.control.unlink(missing_ok=True)
            self.guest.unlink(missing_ok=True)
            self.provider.unlink(missing_ok=True)
            self.sockets.rmdir()
        if self.directory.exists():
            shutil.rmtree(self.directory)
        self.receipt.unlink(missing_ok=True)
