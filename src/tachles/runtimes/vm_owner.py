"""Standalone launchd job. Only this process can reap the exact vfkit child."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
from enum import StrEnum
from pathlib import Path

LAUNCH = b"1"


class Outcome(StrEnum):
    ABSENT = "absent"
    EXITED = "exited"

    def receipt(self, attempt: str) -> str:
        return f"{attempt} {self}"


def wait_for_shutdown(control: socket.socket, child: subprocess.Popen[bytes]) -> None:
    control.settimeout(0.1)
    while child.poll() is None:
        try:
            if not control.recv(1):
                return
        except TimeoutError:
            continue
        except OSError:
            return


def supervise(control: socket.socket, command: list[str]) -> Outcome:
    if control.recv(len(LAUNCH)) != LAUNCH:
        return Outcome.ABSENT
    try:
        child = subprocess.Popen(command, env={"PATH": "/usr/bin:/bin"})
    except OSError:
        return Outcome.ABSENT
    with child:
        try:
            wait_for_shutdown(control, child)
        finally:
            if child.poll() is None:
                child.kill()
    return Outcome.EXITED


def publish(receipt: Path, evidence: str) -> None:
    partial = receipt.with_suffix(".exit.tmp")
    with partial.open("x") as output:
        output.write(evidence)
        output.flush()
        os.fsync(output.fileno())
    partial.replace(receipt)


def main() -> None:
    endpoint, receipt, attempt, *command = sys.argv[1:]
    with socket.socket(socket.AF_UNIX) as control:
        control.connect(endpoint)
        result = supervise(control, command)
        publish(Path(receipt), result.receipt(attempt))


if __name__ == "__main__":
    main()
