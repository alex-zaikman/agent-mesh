"""Launch the installed stdio entry point and drive raw host lifecycle events."""

from __future__ import annotations

import asyncio
import json
import sysconfig
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from mcp.client.stdio import StdioServerParameters


def shim_parameters(path: Path) -> StdioServerParameters:
    """Find the console command installed in the test interpreter's environment."""
    scripts = Path(sysconfig.get_path("scripts"))
    return StdioServerParameters(
        command=str(scripts / "agent-mesh-mcp"), args=["--socket", str(path)]
    )


class MCPProcess:
    """A real stdio process with a legacy MCP host under test control."""

    def __init__(
        self,
        process: asyncio.subprocess.Process,
        stdin: asyncio.StreamWriter,
        stdout: asyncio.StreamReader,
    ) -> None:
        self.process = process
        self.stdin = stdin
        self.stdout = stdout

    async def send(
        self, method: str, params: dict[str, Any], *, request_id: int | None = None
    ) -> None:
        """Emit one request or notification."""
        request = {"jsonrpc": "2.0", "method": method, "params": params}
        if request_id is not None:
            request["id"] = request_id
        self.stdin.write(json.dumps(request).encode() + b"\n")
        await self.stdin.drain()

    async def response(self) -> dict[str, Any]:
        """Read a JSON-RPC object, asserting that stdout contains MCP only."""
        message = json.loads(await self.stdout.readline())
        assert message["jsonrpc"] == "2.0"
        return message

    async def initialize(self) -> None:
        """Negotiate the legacy protocol, including the initialized notification."""
        await self.send(
            "initialize",
            {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "bridge-test", "version": "1"},
            },
            request_id=0,
        )
        response = await self.response()
        assert response["result"]["protocolVersion"] == "2025-11-25"
        await self.send("notifications/initialized", {})


@asynccontextmanager
async def launch_shim(path: Path) -> AsyncGenerator[MCPProcess]:
    """Launch the installed command with real pipes, always reaping it."""
    parameters = shim_parameters(path)
    process = await asyncio.create_subprocess_exec(
        parameters.command,
        *parameters.args,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        assert process.stdin is not None and process.stdout is not None
        yield MCPProcess(process, process.stdin, process.stdout)
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()
