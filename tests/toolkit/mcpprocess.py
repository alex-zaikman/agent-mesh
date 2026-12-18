"""Launch the installed stdio entry point and drive raw host lifecycle events."""

from __future__ import annotations

import asyncio
import json
import os
import sysconfig
from collections.abc import AsyncGenerator
from contextlib import AbstractContextManager, asynccontextmanager, suppress
from pathlib import Path
from typing import Any

from mcp.client.stdio import StdioServerParameters

from agentmesh.spawner.harness import SHIM_COMMAND
from tests.toolkit.processes import pause_stream_reads


def shim_parameters(
    path: Path, *, env: dict[str, str] | None = None
) -> StdioServerParameters:
    """Find the console command installed in the test interpreter's environment."""
    scripts = Path(sysconfig.get_path("scripts"))
    return StdioServerParameters(
        command=str(scripts / SHIM_COMMAND), args=["--socket", str(path)], env=env
    )


class MCPProcess:
    """A real stdio process with a legacy MCP host under test control."""

    def __init__(
        self,
        process: asyncio.subprocess.Process,
        stdin: asyncio.StreamWriter,
        stdout: asyncio.StreamReader,
        transport: asyncio.ReadTransport,
        output_fd: int,
    ) -> None:
        self.process = process
        self.stdin = stdin
        self.stdout = stdout
        self._transport = transport
        self._output_fd = output_fd

    def close_stdout(self) -> None:
        self._transport.close()

    def pause_stdout(self) -> AbstractContextManager[asyncio.Event]:
        """Stop draining stdout and signal when the child begins its reply."""
        return pause_stream_reads(self._transport, self._output_fd)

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
async def launch_shim(
    path: Path, *, parameters: StdioServerParameters | None = None
) -> AsyncGenerator[MCPProcess]:
    """Launch the installed command with real pipes, always reaping it."""
    parameters = parameters or shim_parameters(path)
    read_fd, write_fd = os.pipe()
    with (
        os.fdopen(read_fd, "rb", buffering=0) as output,
        os.fdopen(write_fd, "wb", buffering=0) as child_stdout,
    ):
        process = await asyncio.create_subprocess_exec(
            parameters.command,
            *parameters.args,
            env={**os.environ, **(parameters.env or {})},
            stdin=asyncio.subprocess.PIPE,
            stdout=child_stdout,
        )
        child_stdout.close()
        try:
            assert process.stdin is not None
            reader = asyncio.StreamReader()
            transport, _ = await asyncio.get_running_loop().connect_read_pipe(
                lambda: asyncio.StreamReaderProtocol(reader), output
            )
            try:
                yield MCPProcess(process, process.stdin, reader, transport, read_fd)
            finally:
                transport.close()
        finally:
            if process.returncode is None:
                with suppress(ProcessLookupError):
                    process.kill()
            await process.wait()
