"""Standalone launchd job. Only this process can reap the exact vfkit child."""

import os
import socket
import subprocess
import sys
from pathlib import Path


def supervise(control: socket.socket, command: list[str]) -> str:
    if control.recv(1) != b"1":
        return "absent"
    try:
        child = subprocess.Popen(command, env={"PATH": "/usr/bin:/bin"})
    except OSError:
        return "absent"
    with child:
        control.settimeout(0.1)
        try:
            while child.poll() is None:
                try:
                    if not control.recv(1):
                        break
                except TimeoutError:
                    continue
        except OSError:
            pass
        finally:
            if child.poll() is None:
                child.kill()
            child.wait()
    return "exited"


def main() -> None:
    endpoint, receipt, attempt, *command = sys.argv[1:]
    with socket.socket(socket.AF_UNIX) as control:
        control.connect(endpoint)
        result = supervise(control, command)
        partial = Path(receipt + ".tmp")
        with partial.open("x") as output:
            output.write(f"{attempt} {result}")
            output.flush()
            os.fsync(output.fileno())
        partial.replace(receipt)


if __name__ == "__main__":
    main()
