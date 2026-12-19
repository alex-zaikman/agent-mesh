"""Provision a local broker or run the offline two-agent demo."""

from __future__ import annotations

import argparse
import asyncio
import subprocess
from importlib.metadata import version
from pathlib import Path

from agentmesh.broker.errors import ServerStartError
from agentmesh.broker.installer import install, managed_path, ready_server
from agentmesh.spawner.demo import exchange

# The distribution name in pyproject.toml; the import package is `agentmesh`.
DISTRIBUTION = "agent-mesh-kit"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--version", action="version", version=f"%(prog)s {version(DISTRIBUTION)}"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("setup", help="install or verify the pinned nats-server")
    demo = commands.add_parser("demo", help="exchange a local message")
    demo.add_argument("--nats-server", type=Path, help="use your own broker executable")
    args = parser.parse_args()
    try:
        if args.command == "setup":
            path = managed_path()
            install(path)
            print(f"Ready: {path}")
            return
        executable = args.nats_server.absolute() if args.nats_server else ready_server()
        reply = asyncio.run(exchange(executable, "hello"))
        if reply != "HELLO":
            raise RuntimeError(f"unexpected reply {reply!r}")
        print(f"hello → {reply}")
    except KeyboardInterrupt:
        parser.exit(130, "Interrupted\n")
    except (
        OSError,
        RuntimeError,
        ServerStartError,
        ValueError,
        subprocess.TimeoutExpired,
        ExceptionGroup,
    ) as error:
        parser.exit(
            1,
            f"{error}. Check the broker or use 'agent-mesh demo --nats-server PATH'.\n",
        )
