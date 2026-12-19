"""Launch the optional MCP shim for an agent's Unix socket."""

from __future__ import annotations

import argparse
import asyncio
import os
from pathlib import Path

from pydantic import TypeAdapter, ValidationError

from agentmesh.contract.approval import APPROVAL_OPTION
from agentmesh.contract.conversation import Budget
from agentmesh.contract.storage import STATE_OPTION, Name, Op
from agentmesh.contract.team import (
    ASK_TIMEOUT_OPTION,
    MANAGE_OPTION,
    SOCKET_OPTION,
    VIEW_OPTION,
    WAKE_OPTION,
    Action,
)
from agentmesh.logs.context import child_trace
from agentmesh.settings.wire import WireSettings


def main() -> None:
    """Run the stdio MCP command."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        SOCKET_OPTION, required=True, type=Path, help="agent sidecar socket"
    )
    parser.add_argument(VIEW_OPTION, type=Path)
    parser.add_argument(WAKE_OPTION, action="store_true")
    parser.add_argument(MANAGE_OPTION, action="append", type=Action, default=[])
    parser.add_argument(APPROVAL_OPTION, action="store_true")
    parser.add_argument(
        STATE_OPTION, type=TypeAdapter(dict[Op, list[Name]]).validate_json
    )
    parser.add_argument(ASK_TIMEOUT_OPTION, type=float, default=Budget().timeout)
    args = parser.parse_args()

    try:
        from agentmesh.bridge.mcp import serve  # noqa: PLC0415
    except ModuleNotFoundError as error:
        if error.name not in {"mcp", "aiolimiter"}:
            raise
        parser.exit(2, "Install agent-mesh-kit[mcp] to run the MCP shim.\n")

    try:
        settings = WireSettings()
    except ValidationError:
        parser.exit(2, "Invalid agent-mesh wire settings.\n")

    with child_trace(os.environ):
        asyncio.run(
            serve(
                args.socket,
                settings,
                args.team_view,
                args.wake_only,
                frozenset(args.manage),
                args.approvals,
                args.state,
                args.ask_timeout,
            )
        )
