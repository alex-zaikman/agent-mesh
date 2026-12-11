"""Expose the bridge's message operations to local MCP harnesses."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from aiolimiter import AsyncLimiter
from mcp.server import Server, ServerRequestContext
from mcp.server.stdio import stdio_server
from mcp.shared.exceptions import MCPError
from mcp.types import (
    INVALID_PARAMS,
    CallToolRequestParams,
    CallToolResult,
    ListToolsResult,
    PaginatedRequestParams,
    TextContent,
    Tool,
)
from pydantic import BaseModel, ConfigDict, ValidationError

from agentmesh.bridge.client import BridgeClient
from agentmesh.bridge.errors import BridgeError, RemoteFailure
from agentmesh.contract.envelope import Envelope
from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.protocol import WaitTimeout
from agentmesh.settings.wire import WireSettings

CALLS_PER_SECOND = 20


class ToolArguments(BaseModel):
    """Validate raw MCP arguments without coercing or echoing caller data."""

    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)


class SendArguments(ToolArguments):
    """Address one agent or one configured subject."""

    target: str
    payload: str
    done: bool = False


class WaitArguments(ToolArguments):
    """Wait up to the supplied number of seconds."""

    timeout: WaitTimeout | None = None


class SendResult(BaseModel):
    """Identify the published message."""

    message_id: UUID


class WaitResult(BaseModel):
    """Return a delivery, or null after a timeout."""

    message: Envelope | None


@dataclass(frozen=True)
class ToolDefinition:
    """Pair the advertised schema with its validated implementation."""

    schema: Tool
    invoke: Callable[[dict[str, object]], Awaitable[BaseModel]]


def _define[Arguments: ToolArguments, Result: BaseModel](
    name: str,
    description: str,
    arguments: type[Arguments],
    result: type[Result],
    handler: Callable[[Arguments], Awaitable[Result]],
) -> ToolDefinition:
    async def invoke(raw: dict[str, object]) -> BaseModel:
        return await handler(arguments.model_validate(raw))

    return ToolDefinition(
        Tool(
            name=name,
            description=description,
            input_schema=arguments.model_json_schema(),
            output_schema=result.model_json_schema(mode="serialization"),
        ),
        invoke,
    )


class Shim:
    """Own tool dispatch and lazily connect to the assigned sidecar."""

    def __init__(self, path: Path, settings: WireSettings) -> None:
        self._path = path
        self._settings = settings
        self._lifecycle = asyncio.Lock()
        self._client: BridgeClient | None = None
        self._budget = AsyncLimiter(CALLS_PER_SECOND, 1)
        definitions = (
            _define(
                "send_message",
                "Send text to an agent or a named subject and return its message ID.",
                SendArguments,
                SendResult,
                self._send,
            ),
            _define(
                "wait_for_message",
                "Receive the next message. Set a timeout in seconds, or use zero to poll.",
                WaitArguments,
                WaitResult,
                self._wait,
            ),
        )
        self._tools = {definition.schema.name: definition for definition in definitions}

    async def _connection(self) -> BridgeClient:
        async with self._lifecycle:
            if self._client is not None:
                if not self._client.closed:
                    return self._client
                await self._client.close()
            self._client = await BridgeClient.open(self._path, settings=self._settings)
            return self._client

    async def _send(self, arguments: SendArguments) -> SendResult:
        client = await self._connection()
        message_id = await client.send(
            arguments.target, arguments.payload, done=arguments.done
        )
        return SendResult(message_id=message_id)

    async def _wait(self, arguments: WaitArguments) -> WaitResult:
        client = await self._connection()
        return WaitResult(message=await client.wait(arguments.timeout))

    async def list_tools(
        self,
        _context: ServerRequestContext[None],
        _params: PaginatedRequestParams | None,
    ) -> ListToolsResult:
        """Advertise a stable tool catalog without connecting to the sidecar."""
        return ListToolsResult(
            tools=[definition.schema for definition in self._tools.values()]
        )

    async def call_tool(
        self, _context: ServerRequestContext[None], params: CallToolRequestParams
    ) -> CallToolResult:
        """Validate and run one MCP operation."""
        if not self._budget.has_capacity():
            return _error("Tool call rate limit reached.")
        await self._budget.acquire()
        definition = self._tools.get(params.name)
        if definition is None:
            raise MCPError(code=INVALID_PARAMS, message="Unknown tool")
        try:
            result = await definition.invoke(params.arguments or {})
        except ValidationError:
            return _error("Invalid tool arguments.")
        except RemoteFailure as error:
            return _error(f"Sidecar request failed ({error.code}).")
        except ProtocolError:
            return _error(
                "The request could not be encoded within the sidecar wire limits."
            )
        except BridgeError as error:
            return _error(str(error))

        data = result.model_dump(mode="json")
        return CallToolResult(
            content=[
                TextContent(type="text", text=json.dumps(data, ensure_ascii=False))
            ],
            structured_content=data,
        )

    async def close(self) -> None:
        """Release the owned socket once the MCP server has stopped."""
        if self._client is not None:
            await self._client.close()


def _error(message: str) -> CallToolResult:
    return CallToolResult(
        content=[TextContent(type="text", text=message)], is_error=True
    )


async def serve(path: Path, settings: WireSettings) -> None:
    """Serve stdio until the harness closes its input."""
    shim = Shim(path, settings)
    server = Server(
        "agent-mesh", on_list_tools=shim.list_tools, on_call_tool=shim.call_tool
    )
    try:
        async with stdio_server() as (reader, writer):
            await server.run(reader, writer, server.create_initialization_options())
    finally:
        await shim.close()
