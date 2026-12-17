"""Send a request and receive a reply through a local agent mesh."""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path

from agentmesh.spawner.demo import exchange


def main() -> None:
    """Run the example with a caller-provided broker executable."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("nats_server", type=Path, help="path to a local nats-server")
    parser.add_argument("--message", default="hello", help="text to send to the worker")
    args = parser.parse_args()
    print(asyncio.run(exchange(args.nats_server, args.message)))


if __name__ == "__main__":
    main()
