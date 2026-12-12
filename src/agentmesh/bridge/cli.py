"""Launch the optional MCP shim for an agent's Unix socket."""

from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path

from pydantic import ValidationError

from agentmesh.logs.context import child_correlation
from agentmesh.settings.wire import WireSettings


def main() -> None:
    """Run the stdio MCP command."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--socket", required=True, type=Path, help="agent sidecar socket"
    )
    args = parser.parse_args()

    try:
        from agentmesh.bridge.mcp import serve  # noqa: PLC0415
    except ModuleNotFoundError as error:
        if error.name not in {"mcp", "aiolimiter"}:
            raise
        parser.exit(2, "Install agent-mesh[mcp] to run the MCP shim.\n")

    try:
        settings = WireSettings()
    except ValidationError:
        parser.exit(2, "Invalid agent-mesh wire settings.\n")

    with child_correlation(os.environ):
        asyncio.run(serve(args.socket, settings))
