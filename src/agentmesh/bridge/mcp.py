"""Expose the bridge's message operations to local MCP harnesses."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from uuid import UUID

from aiolimiter import AsyncLimiter
from anyio import CancelScope, current_time
from mcp.client import Client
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
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    RootModel,
    TypeAdapter,
    ValidationError,
)

from agentmesh.bridge.client import BridgeClient, ResponseTrace, response_trace
from agentmesh.bridge.errors import BridgeError, RemoteFailure, SendUnconfirmed
from agentmesh.bridge.stdio import mcp_input, mcp_output
from agentmesh.bridge.storage import StateClient, StateError
from agentmesh.contract.approval import APPROVAL_TOOL, Consent, Proposal
from agentmesh.contract.conversation import Budget
from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.files import ARGUMENTS as STATE_ARGUMENTS
from agentmesh.contract.files import Put, Result
from agentmesh.contract.protocol import (
    STORAGE_REFUSED,
    WAIT_REQUIRES_IDLE,
    Delegation,
    FailureCode,
    Received,
    Refused,
    SendAction,
    SendReceipt,
    WaitTimeout,
)
from agentmesh.contract.storage import Op, Status
from agentmesh.contract.team import (
    ARGUMENTS,
    ASK_TOOL,
    DESTINATIONS,
    PARTICIPANTS,
    SEND_TOOL,
    WAIT_TOOL,
    Action,
    Destinations,
    ListAgents,
    ManagementResult,
    Participants,
    TeamView,
)
from agentmesh.contract.trace import TRACE_ID_FIELD, MessageRef, TraceId
from agentmesh.logs.context import (
    current_delivery,
    message_context,
)
from agentmesh.settings.wire import WireSettings

CALLS_PER_SECOND = 20
STDOUT_DRAIN_GRACE = 0.25


class ToolArguments(BaseModel):
    """Validate raw MCP arguments without coercing or echoing caller data."""

    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)


class SendArguments(ToolArguments):
    """Reply to a delivery or delegate a child task."""

    action: SendAction = Field(
        description='A reply kind such as "result", or {"delegate_to": "worker"} for granted child work.'
    )
    payload: str = Field(description="The message as text.")
    in_reply_to: UUID = Field(strict=False, description="The received message ID.")
    conversation_id: UUID = Field(
        strict=False, description="The received conversation ID."
    )
    operation_id: UUID | None = Field(
        default=None, strict=False, description="Reuse only for an identical retry."
    )


class SendResult(RootModel[SendReceipt | Refused]):
    # MCP 2025-11-25 requires an explicit object root even for a union.
    model_config = ConfigDict(json_schema_extra={"type": "object"})


class WaitArguments(ToolArguments):
    """Wait up to the supplied number of seconds."""

    timeout: WaitTimeout | None = Field(
        default=None,
        description="Nonnegative seconds, zero to poll, or null to use the default.",
    )


class WaitResult(BaseModel):
    """Return a delivery, or null after a timeout."""

    message: Received | None


class AskArguments(ToolArguments):
    """Ask a peer and wait for the matching reply in this turn."""

    peer: str = Field(description="The teammate to ask.")
    payload: str = Field(description="The message as text.")
    in_reply_to: UUID = Field(strict=False, description="The received message ID.")
    conversation_id: UUID = Field(
        strict=False, description="The received conversation ID."
    )


class AskResult(BaseModel):
    """Return the matching peer reply."""

    payload: str


@dataclass(frozen=True)
class ToolDefinition:
    """Pair the advertised schema with its validated implementation."""

    schema: Tool
    invoke: Callable[[dict[str, object]], Awaitable[BaseModel]]


def _output_schema(model: type[BaseModel]) -> dict:
    schema = model.model_json_schema(mode="serialization")
    if model in (Consent, ManagementResult, Result):
        schema["properties"][TRACE_ID_FIELD] = TypeAdapter(TraceId).json_schema(
            mode="serialization"
        )
    return schema


def _define[Arguments: BaseModel, Result: BaseModel](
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
            output_schema=_output_schema(result),
        ),
        invoke,
    )


def _project_writes(schema: dict, buckets: list[str], readable: list[str]) -> None:
    conditional = [name for name in buckets if name in readable]
    if not conditional:
        schema["properties"]["expected"] = {"type": "null"}
    elif conditional != buckets:
        schema["if"] = {
            "required": ["expected"],
            "properties": {"expected": {"type": "string"}},
        }
        schema["then"] = {"properties": {"bucket": {"enum": conditional}}}


class Shim:
    """Own tool dispatch and lazily connect to the assigned sidecar."""

    def __init__(
        self,
        path: Path,
        settings: WireSettings,
        view: Path | None = None,
        wake_only: bool = False,
        actions: frozenset[Action] = frozenset(),
        approvals: bool = False,
        state: dict[Op, list[str]] | None = None,
        ask_timeout: float = Budget().timeout,
    ) -> None:
        self._path = path
        self._settings = settings
        self._ask_timeout = ask_timeout
        self._lifecycle = asyncio.Lock()
        self._client: BridgeClient | None = None
        self._budget = AsyncLimiter(CALLS_PER_SECOND, 1)
        self._view = view
        self._state = StateClient(path, settings)
        self._state_calls: set[asyncio.Task] = set()
        self._tools = self._message_tools(wake_only)
        catalog = state or {}
        for op, buckets in catalog.items():
            self._tools[op] = self._state_tool(op, buckets, catalog.get(Op.GET, []))
        if view is not None:
            self._add_team_tools()
        self._add_management_tools(approvals, actions)

    def _message_tools(self, wake_only: bool) -> dict[str, ToolDefinition]:
        definitions = (
            _define(
                SEND_TOOL,
                "Choose a kind from the delivery actions. Closed conversations allow no replies. Read grant on the delivery; delegate only when it is present.",
                SendArguments,
                SendResult,
                self._send,
            ),
            _define(
                WAIT_TOOL,
                "Receive the next message. Set a timeout in seconds, or use zero to poll.",
                WaitArguments,
                WaitResult,
                self._wait,
            ),
            _define(
                ASK_TOOL,
                "Ask a peer and wait for the matching reply in this turn.",
                AskArguments,
                AskResult,
                self._ask,
            ),
        )
        hidden = {WAIT_TOOL} if wake_only else {ASK_TOOL}
        return {d.schema.name: d for d in definitions if d.schema.name not in hidden}

    def _add_team_tools(self) -> None:
        self._tools[PARTICIPANTS] = _define(
            PARTICIPANTS,
            "List visible teammates.",
            ToolArguments,
            Participants,
            self._participants,
        )
        self._tools[DESTINATIONS] = _define(
            DESTINATIONS,
            "List permitted routes.",
            ToolArguments,
            Destinations,
            self._destinations,
        )

    def _add_management_tools(
        self, approvals: bool, actions: frozenset[Action]
    ) -> None:
        if approvals:
            self._tools[APPROVAL_TOOL] = _define(
                APPROVAL_TOOL,
                "Request consent for one action using this wake's conversation, message ID and attempt. Use a new operation UUID per proposal. Never include secrets. Only approved means consent.",
                Proposal,
                Consent,
                self._approve,
            )
        for action in sorted(actions):
            self._tools[action] = _define(
                action,
                "Manage direct children using this wake's message ID, conversation and attempt.",
                ARGUMENTS[action],
                ManagementResult,
                partial(self._manage, action),
            )

    def _state_tool(
        self, op: Op, buckets: list[str], readable: list[str]
    ) -> ToolDefinition:
        model = STATE_ARGUMENTS[op]
        schema = model.model_json_schema()
        if "bucket" in schema["properties"]:
            schema["properties"]["bucket"]["enum"] = buckets
        if op == Op.PUT:
            _project_writes(schema, buckets, readable)

        async def invoke(raw: dict[str, object]) -> Result:
            values = dict(raw)
            if model is Put:
                values.setdefault("expected", None)
            args = model.model_validate_json(json.dumps(values))
            self._reserve_state_call()
            return await self._state.invoke(op, args)

        return ToolDefinition(
            Tool(
                name=op.value,
                description="Shared state on this launch. Bytes use base64, revisions use decimal strings. Do not retry an unknown mutation.",
                input_schema=schema,
                output_schema=_output_schema(Result),
            ),
            invoke,
        )

    def _reserve_state_call(self) -> None:
        # The stdio dispatcher owns the request task through response handoff.
        task = asyncio.current_task()
        if task is None:
            raise RuntimeError("state call requires a request task")
        if len(self._state_calls) >= CALLS_PER_SECOND:
            raise StateError(Status.FULL)
        self._state_calls.add(task)
        task.add_done_callback(self._state_calls.discard)

    async def _approve(self, args: Proposal) -> Consent:
        return await (await self._connection()).request_approval(args)

    async def _manage(self, action: Action, args: ListAgents) -> ManagementResult:
        return await (await self._connection()).manage(action, args)

    def _read(self) -> TeamView:
        if self._view is not None:
            try:
                return TeamView.model_validate_json(self._view.read_bytes())
            except OSError, ValidationError:
                pass
        raise BridgeError("Team view unavailable.")

    async def _participants(self, _: ToolArguments) -> Participants:
        view = self._read()
        return Participants(caller=view.caller, participants=view.participants)

    async def _destinations(self, _: ToolArguments) -> Destinations:
        return Destinations(destinations=self._read().destinations)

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
        parent = MessageRef(
            message_id=arguments.in_reply_to, conversation_id=arguments.conversation_id
        )
        if isinstance(arguments.action, Delegation):
            result = await client.delegate(
                arguments.action.delegate_to,
                arguments.payload,
                parent=parent,
                operation_id=arguments.operation_id,
            )
        else:
            result = await client.reply(
                arguments.action,
                arguments.payload,
                parent=parent,
                operation_id=arguments.operation_id,
            )
        return SendResult(root=result)

    async def _wait(self, arguments: WaitArguments) -> WaitResult:
        client = await self._connection()
        return WaitResult(message=await client.wait(arguments.timeout))

    async def _ask(self, arguments: AskArguments) -> AskResult:
        client = await self._connection()
        parent = MessageRef(
            message_id=arguments.in_reply_to, conversation_id=arguments.conversation_id
        )
        try:
            sent = await client.delegate(
                arguments.peer, arguments.payload, parent=parent
            )
        except BridgeError as error:
            raise BridgeError("turn_failed") from error
        if isinstance(sent, Refused):
            raise BridgeError(str(sent.code))
        try:
            while True:
                message = await client.wait_reply(self._ask_timeout, sent.message_id)
                if message is None:
                    raise BridgeError("timeout")
                if message.in_reply_to == sent.message_id:
                    return AskResult(payload=message.payload)
        except BridgeError as error:
            if str(error) == "timeout":
                raise
            raise BridgeError("turn_failed") from error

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
        definition = self._tools.get(params.name)
        if definition is None:
            raise MCPError(code=INVALID_PARAMS, message="Unknown tool")
        if not self._budget.has_capacity():
            return _error(
                "Tool call rate limit reached. Wait briefly before trying again."
            )
        await self._budget.acquire()
        with response_trace.set(ResponseTrace()):
            return await self._invoke(definition, params)

    async def _invoke(
        self, definition: ToolDefinition, params: CallToolRequestParams
    ) -> CallToolResult:
        try:
            result = await definition.invoke(params.arguments or {})
        except ValidationError as error:
            return _invalid_arguments(definition.schema, error)
        except StateError as error:
            return _error(error.status.value, response_trace.get())
        except RemoteFailure as error:
            return _remote_error(error)
        except SendUnconfirmed as error:
            return _error(
                f"{error} Recover with the same operation ID {error.operation_id}.",
                error,
            )
        except ProtocolError:
            return _error(
                "The request could not be encoded within the sidecar wire limits."
            )
        except BridgeError as error:
            return _error(str(error))

        return _success(result)

    async def close(self) -> None:
        """Release the owned socket once the MCP server has stopped."""
        await self._state.close()
        if self._client is not None:
            await self._client.close()


async def call_tool(
    client: Client, name: str, arguments: dict[str, object] | None = None
) -> CallToolResult:
    """Supply a delivery reference when the caller omits it."""
    parent = current_delivery()
    # Never mix caller-supplied IDs with the active delivery.
    if (
        name in {SEND_TOOL, ASK_TOOL}
        and parent is not None
        and arguments
        and not {"conversation_id", "in_reply_to"}.intersection(arguments)
    ):
        arguments = {
            **arguments,
            "conversation_id": str(parent.conversation_id),
            "in_reply_to": str(parent.message_id),
        }
    return await client.call_tool(name, arguments)


@asynccontextmanager
async def receive_message(
    client: Client, timeout: float | None = None
) -> AsyncGenerator[Received | None]:
    """Receive through MCP and scope subsequent host calls to the delivery."""
    result = await call_tool(client, WAIT_TOOL, {"timeout": timeout})
    if result.is_error:
        raise BridgeError("MCP inbox wait failed")
    message = WaitResult.model_validate_json(
        json.dumps(result.structured_content)
    ).message
    if message is None:
        yield None
        return
    with message_context(message):
        yield message


def _trace_fields(
    source: ResponseTrace | RemoteFailure | SendUnconfirmed | None,
) -> dict[str, str]:
    if source and source.trace_id:
        return {TRACE_ID_FIELD: source.trace_id.hex}
    return {}


def _success(result: BaseModel) -> CallToolResult:
    data = result.model_dump(mode="json")
    data.update(_trace_fields(response_trace.get()))
    return CallToolResult(
        content=[TextContent(type="text", text=json.dumps(data, ensure_ascii=False))],
        structured_content=data,
    )


def _error(
    message: str, source: ResponseTrace | RemoteFailure | SendUnconfirmed | None = None
) -> CallToolResult:
    return CallToolResult(
        content=[TextContent(type="text", text=message)],
        is_error=True,
        structured_content=_trace_fields(source) or None,
    )


def _invalid_arguments(tool: Tool, error: ValidationError) -> CallToolResult:
    fields = tool.input_schema["properties"]
    problems = error.errors(
        include_input=False, include_context=False, include_url=False
    )
    hints: dict[str, str] = {}
    for problem in problems:
        if problem["type"] == "extra_forbidden":
            hints["extra"] = "Remove arguments absent from the tool schema."
        elif (
            problem["loc"]
            and isinstance(field := problem["loc"][0], str)
            and field in fields
        ):
            hints[field] = (
                f"{field}: {fields[field].get('description', 'Check the tool schema.')}"
            )
    return _error(" ".join(("Invalid tool arguments.", *hints.values())))


def _remote_error(error: RemoteFailure) -> CallToolResult:
    code = error.code
    if code == FailureCode.INVALID_REQUEST and error.detail == WAIT_REQUIRES_IDLE:
        return _error(WAIT_REQUIRES_IDLE, error)
    match code:
        case FailureCode.SEND_REFUSED:
            hint = "Choose a permitted target."
        case FailureCode.INVALID_REQUEST:
            hint = "Check the tool arguments and message size before trying again."
        case FailureCode.STORAGE_REFUSED:
            hint = STORAGE_REFUSED
        case FailureCode.INTERNAL:
            hint = "Check that the sidecar is healthy before trying again."
    return _error(f"Sidecar request failed ({code}). {hint}", error)


async def serve(
    path: Path,
    settings: WireSettings,
    view: Path | None = None,
    wake_only: bool = False,
    actions: frozenset[Action] = frozenset(),
    approvals: bool = False,
    state: dict[Op, list[str]] | None = None,
    ask_timeout: float = Budget().timeout,
) -> None:
    """Serve stdio until the harness closes its input."""
    shim = Shim(path, settings, view, wake_only, actions, approvals, state, ask_timeout)
    server = Server(
        "agent-mesh", on_list_tools=shim.list_tools, on_call_tool=shim.call_tool
    )
    with (
        CancelScope() as transport,
        mcp_output(transport, settings.io_timeout) as output,
    ):
        async with (
            mcp_input() as source,
            stdio_server(stdin=source, stdout=output) as (reader, writer),
        ):
            try:
                await server.run(reader, writer, server.create_initialization_options())
            finally:
                await shim.close()
                # The SDK can still be writing a reply after it observes stdin EOF.
                transport.deadline = current_time() + STDOUT_DRAIN_GRACE
