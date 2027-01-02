"""Scripted CLI peer. Talk to the installed shim as an MCP host."""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import sys
import tomllib
import traceback
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from uuid import uuid4

from mcp import Client
from mcp.client.stdio import StdioServerParameters

# A launcher forwards this variable to select a script instead of a role.
PLAY_ENV = "TACHLES_VENDOR_PLAY"
DEV_TEAM = "dev_team"
FIRST_PATCH, REVISED_PATCH, SHIPPED = "patch", "patch with a test", "shipped"

type Call = Callable[..., Awaitable[dict[str, Any]]]


async def dev_team(
    call: Call,
    delivery: dict[str, Any],
    current: dict[str, str],
    opener: dict[str, str],
) -> dict[str, Any]:
    """Play the developer or the reviewer, whichever this delivery addresses."""
    match delivery["kind"], delivery["sender"]:
        case "request", "lead":
            action, payload, parent = {"delegate_to": "reviewer"}, FIRST_PATCH, current
        case "request", _:
            action, payload, parent = "changes", "add a test", current
        case "changes", _:
            action, payload, parent = "revision", REVISED_PATCH, current
        case "revision", _:
            await call(
                "send_message",
                **current,
                action={"delegate_to": "release"},
                payload=REVISED_PATCH,
            )
            action, payload, parent = "approve", "approved", current
        case "approve", _:
            action, payload, parent = "result", SHIPPED, opener
        case _:
            raise ValueError("unexpected delivery")
    return await call("send_message", **parent, action=action, payload=payload)


def flag(key: str) -> str:
    return sys.argv[sys.argv.index(key) + 1]


def configuration() -> tuple[str, dict[str, Any]]:
    if sys.argv[1] == "exec":
        config = tomllib.loads("\n".join(value for value in sys.argv if "=" in value))
        return config["developer_instructions"], config["mcp_servers"]["mesh"]
    if "--mesh" in sys.argv:
        return flag("--role"), json.loads(Path(flag("--mesh")).read_text())[
            "mcpServers"
        ]["mesh"]
    if "--workspace" in sys.argv:
        return Path("AGENTS.md").read_text(), json.loads(
            Path(".cursor/mcp.json").read_text()
        )["mcpServers"]["mesh"]
    role = Path(flag("--append-system-prompt-file")).read_text()
    return role, json.loads(Path(flag("--mcp-config")).read_text())["mcpServers"][
        "mesh"
    ]


def wait_for_worker() -> None:
    with Path("answer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)


async def ask_peer(
    client: Client, peer: str, payload: str, parent: dict[str, str]
) -> str:
    asked = await client.call_tool("ask", {"peer": peer, "payload": payload, **parent})
    if asked.is_error:
        detail = asked.content[0].text if asked.content else "ask failed"
        Path("ask-error").write_text(detail)
        raise RuntimeError(detail)
    assert asked.structured_content is not None
    return str(asked.structured_content["payload"])


async def main(result_appendix: str) -> None:
    if sys.argv[1:] == ["mcp", "enable", "mesh"]:
        assert "mesh" in json.loads(Path(".cursor/mcp.json").read_text())["mcpServers"]
        return
    if os.environ.get("CAPTURE_TELEMETRY"):
        Path("telemetry.json").write_text(
            json.dumps(
                {
                    key: value
                    for key, value in os.environ.items()
                    if key.startswith(
                        ("TRACE", "TACHLES_TRACE", "OTEL_", "CLAUDE_CODE_")
                    )
                }
                | {"arguments": sys.argv[1:]}
            )
        )
    full_role, server = configuration()
    lines = full_role.splitlines()
    team = bool(lines) and lines[-1] == result_appendix
    role = lines[0] if team else lines[-1]
    wake = json.load(sys.stdin)
    if "--mesh" in sys.argv:
        wake = {"delivery": wake["context"], "payload": wake["text"]}
    Path("wake.json").write_text(json.dumps(wake))
    delivery = wake["delivery"]
    parent = {
        "conversation_id": delivery["conversation_id"],
        "in_reply_to": delivery["message_id"],
    }
    current = parent
    ref = {**parent, "delivery_attempt": delivery["delivery_attempt"]}
    path = Path(delivery["task_id"])
    session = str(uuid4())
    if delivery["kind"] in ("answer", "result"):
        assert path.exists()
    if path.exists():
        saved = json.loads(path.read_bytes())
        session = saved["session"]
        assert session in sys.argv
        if role not in ("worker", "owner"):
            parent = saved["parent"]
    else:
        path.write_text(
            json.dumps({"session": session, "parent": parent, "first": wake["payload"]})
        )
    async with Client(
        StdioServerParameters(command=server["command"], args=server["args"])
    ) as client:

        async def call(tool: str, **kwargs: Any) -> dict[str, Any]:
            response = await client.call_tool(tool, kwargs)
            assert not response.is_error, response
            assert response.structured_content is not None
            return response.structured_content

        tools = [tool.name for tool in (await client.list_tools()).tools]
        assert "wait_for_message" not in tools
        assert "ask" in tools
        if role in ("approved", "unapproved"):
            expected = {"list_participants", "list_destinations", "send_message", "ask"}
            if role == "approved":
                expected.add("request_approval")
            assert set(tools) == expected
        if role in ("manager", "reviewer"):
            assert set(tools) == {
                "list_participants",
                "list_destinations",
                "send_message",
                "ask",
                "spawn_agent",
                "list_agents",
                "replace_agent",
                "stop_agent",
            }
        if role == "storage":
            assert set(tools) == {"send_message", "ask", "kv_put"}
            await call("kv_put", bucket="data", key="job", data="b2s=")
        if role == "checker":
            assert set(tools) == {
                "list_participants",
                "list_destinations",
                "send_message",
                "ask",
            }
            wake["payload"] = json.dumps("checked " + json.loads(wake["payload"]))
        if "list_participants" in tools:
            await call("list_participants")
            await call("list_destinations")
        if os.environ.get(PLAY_ENV) == DEV_TEAM:
            receipt = await dev_team(call, delivery, current, parent)
        elif team and role in ("reverse", "You reverse the task."):
            if role == "You reverse the task.":
                assert "Reverse the characters of the received task text" in full_role
            receipt = await call(
                "send_message",
                **parent,
                action="result",
                payload=wake["payload"][::-1],
            )
        elif team and role in ("review", "You review the result."):
            if role == "You review the result.":
                assert (
                    "Reply with only ok: and a space, then the received text."
                    in full_role
                )
            receipt = await call(
                "send_message",
                **parent,
                action="result",
                payload=f"ok: {wake['payload']}",
            )
        elif team and role == "silent":
            receipt = {"message_id": delivery["message_id"]}
        elif team and role == "You lead.":
            assert (
                "Ask developer to reverse the characters of the task text" in full_role
            )
            assert "then ask reviewer to review that reversed text" in full_role
            written = await ask_peer(client, "developer", wake["payload"], parent)
            reviewed = await ask_peer(client, "reviewer", written, parent)
            receipt = await call(
                "send_message",
                **parent,
                action="result",
                payload=reviewed,
            )
        elif role.startswith(("ask:", "dispatch:")):
            action, peer = role.split(":", 1)
            payload = wake["payload"]
            if action == "dispatch":
                action, payload = payload.split(":", 1)
            if action == "delegate":
                await call(
                    "send_message",
                    **parent,
                    action={"delegate_to": peer},
                    payload=payload,
                )
                result = payload
            elif action == "ask":
                result = await ask_peer(client, peer, payload, parent)
            else:
                raise ValueError("unexpected action")
            receipt = await call(
                "send_message", **parent, action="result", payload=result
            )
        elif role in ("worker", "owner"):
            match delivery["kind"]:
                case "request":
                    receipt = await call(
                        "send_message", **parent, action="question", payload="suffix?"
                    )
                case "question":
                    await asyncio.to_thread(wait_for_worker)
                    receipt = await call(
                        "send_message", **parent, action="answer", payload="雪"
                    )
                case "answer":
                    receipt = await call(
                        "send_message",
                        **parent,
                        action="result",
                        payload=saved["first"] + wake["payload"],
                    )
                case "result":
                    receipt = {"message_id": delivery["message_id"]}
                case _:
                    raise ValueError("unexpected delivery")
        elif role in ("manager", "reviewer") and delivery["kind"] == "request":
            target, alias = (
                ("reviewer", "review") if role == "manager" else ("checker", "check")
            )
            args = dict(
                **ref,
                name=target,
                harness=alias,
                role=target,
                purpose=target,
                operation_id=str(uuid4()),
            )
            result = await call("spawn_agent", **args)
            assert result["result"] == "ok", result
            assert await call("spawn_agent", **args) == result
            assert (await call("spawn_agent", **(args | {"purpose": "changed"})))[
                "result"
            ] == "conflict"
            assert (await call("list_agents", **ref))["children"][0][
                "launch_id"
            ] == result["launch_id"]
            receipt = await call(
                "send_message",
                **parent,
                action={"delegate_to": target},
                payload=wake["payload"],
            )
        else:
            if role in ("manager", "reviewer"):
                child = (await call("list_agents", **ref))["children"][0]
                args = dict(
                    **ref,
                    launch_id=child["launch_id"],
                    operation_id=str(uuid4()),
                    role="successor",
                )
                new = await call("replace_agent", **args)
                assert new["result"] == "ok", new
                assert await call("replace_agent", **args) == new
                assert (
                    await call(
                        "stop_agent",
                        **ref,
                        launch_id=child["launch_id"],
                        operation_id=str(uuid4()),
                    )
                )["result"] == "denied"
                stop = dict(
                    **ref, launch_id=new["launch_id"], operation_id=str(uuid4())
                )
                assert (await call("stop_agent", **stop))["result"] == "ok"
                assert (await call("stop_agent", **stop))["result"] == "ok"
                assert (await call("list_agents", **ref))["children"] == []
            receipt = await call(
                "send_message", **parent, action="result", payload=wake["payload"]
            )
        assert "message_id" in receipt, receipt
    if "--mesh" in sys.argv:
        sys.stdout.write(json.dumps({"ok": True, "session": session}))
    elif sys.argv[1] == "exec":
        sys.stdout.write(
            json.dumps({"type": "thread.started", "thread_id": session})
            + '\n{"type":"turn.completed","usage":{"input_tokens":17,"output_tokens":6}}\n'
        )
    else:
        sys.stdout.write(
            json.dumps(
                {
                    "type": "result",
                    "is_error": False,
                    "session_id": session,
                    "usage": {"input_tokens": 17, "output_tokens": 6},
                    "total_cost_usd": 0.01,
                }
            )
        )


def run(result_appendix: str) -> None:
    try:
        asyncio.run(main(result_appendix))
    except BaseException:
        Path("failure").write_text(traceback.format_exc())
        raise
