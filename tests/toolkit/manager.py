"""Qualify the installed Codex App Server with a loopback Responses provider."""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from aiohttp import web
from aiohttp.test_utils import TestServer

from agentmesh.contract.team import SEND_TOOL
from agentmesh.spawner import (
    HarnessConfig,
    HarnessProfile,
    Kind,
    Manager,
    Mesh,
    open_mesh,
    serve_worker,
)
from agentmesh.spawner.harness import prepare
from agentmesh.steering.chat import Approval, Decision, Update
from tests.toolkit.chat import LocalChat, Workforce
from tests.toolkit.faults import entry, file_card
from tests.toolkit.hub import PEER, ROUTE, hub
from tests.toolkit.mcpprocess import shim_parameters
from tests.toolkit.ports import ANY_FREE_PORT
from tests.toolkit.servers import pinned

logger = logging.getLogger(__name__)


type Call = dict[str, str]
type Step = Callable[[dict[str, str]], Call]


def file_change(_: dict[str, str]) -> Call:
    patch = "apply_patch <<'PATCH'\n*** Begin Patch\n*** Add File: sample.txt\n+hello\n*** End Patch\nPATCH"
    return {"name": "exec_command", "arguments": json.dumps({"cmd": patch})}


def send(action: str) -> Step:
    def message(delivery: dict[str, str]) -> Call:
        return {
            "namespace": "mcp__mesh",
            "name": SEND_TOOL,
            "arguments": json.dumps(
                {
                    "action": action,
                    "conversation_id": delivery["conversation_id"],
                    "in_reply_to": delivery["message_id"],
                    "payload": action,
                }
            ),
        }

    return message


class Provider:
    def __init__(self, *steps: Step | None) -> None:
        self.steps = iter(steps)

    async def responses(self, request: web.Request) -> web.Response:
        body = await request.json()
        prompt = next(
            item["content"][0]["text"]
            for item in reversed(body["input"])
            if item.get("role") == "user" and item["content"][0]["text"].startswith("{")
        )
        delivery = json.loads(prompt)["delivery"]
        events: list[dict[str, object]] = [
            {"type": "response.created", "response": {"id": "resp_1"}}
        ]
        if step := next(self.steps):
            call = {"type": "function_call", "call_id": str(uuid4()), **step(delivery)}
            events.append({"type": "response.output_item.done", "item": call})
        events.append(
            {
                "type": "response.completed",
                "response": {"id": "resp_1", "output": [], "status": "completed"},
            }
        )
        return web.Response(
            text="".join(
                f"event: {event['type']}\ndata: {json.dumps(event)}\n\n"
                for event in events
            ),
            content_type="text/event-stream",
        )


async def exercise(chat: LocalChat, target: Path) -> None:
    # Exercise App Server events larger than the default subprocess buffer.
    root = chat.send("友" * 25_000)

    async def expect(text: str) -> None:
        thread, message, _ = await chat.posts.get()
        assert (thread, message) == (root.thread, Update(text))

    async def decide(accept: bool) -> None:
        thread, message, post = await chat.posts.get()
        assert thread == root.thread and isinstance(message, Approval), message
        assert 'Target: sample.txt\nReason: "hello\\n"' in message.text
        assert not target.exists()
        chat.incoming.put_nowait(
            Decision("owner", thread, post.id, message.token, accept)
        )
        status = "Approval" if accept else "Denial"
        await expect(f"{status} recorded. Awaiting the caller's outcome.")
        if accept:
            await expect("Confirmed creation of sample.txt.")
            assert target.read_bytes() == b"hello\n"
            target.unlink()
        else:
            await expect("Codex declined the file change.")
            assert not target.exists()
        logger.info("%s verified at %s", status, target.name)

    await expect("update")
    await decide(False)
    chat.send("again", root.thread)
    await expect("Sent to the manager.")
    await decide(True)
    await decide(False)
    await expect("result")
    chat.incoming.put_nowait(None)


async def remote_exercise(
    root: Path, config: HarnessConfig, modes: tuple[bool, bool]
) -> None:
    team = Workforce(root)
    target = config.workspace / "sample.txt"
    spec = prepare(ROUTE, "codex", config, None, None, None)
    async with (
        asyncio.timeout(50),
        hub(root, modes) as (a, b),
        asyncio.TaskGroup() as services,
        team.configured(team.chat, "owner", local=False) as host,
    ):
        services.create_task(serve_worker(b, "owner", ROUTE, spec))
        await host.team.attach_remote(a, "owner", PEER, ROUTE)
        async with asyncio.TaskGroup() as jobs:
            jobs.create_task(host.run())
            thread, opening = await team.start()
            await team.manager.client.delegate("peer", "file", parent=opening)
            operations = set()
            for approve, decision, effect in (
                (False, "denied", "declined"),
                (True, "approved", "created"),
                (False, "denied", "declined"),
            ):
                choice = await file_card(team, thread, approve)
                assert not target.exists()
                team.chat.incoming.put_nowait(choice)
                status = "Approval" if approve else "Denial"
                await team.post(
                    thread, Update(f"{status} recorded. Awaiting the caller's outcome.")
                )
                original, report, _ = await team.chat.posts.get()
                row = await entry(a, choice)
                evidence = row.outcome.evidence
                assert evidence.assignment.task == opening.task_id
                assert evidence.operation not in operations
                operations.add(evidence.operation)
                assert (row.decision, row.outcome.received, row.outcome.effect) == (
                    decision,
                    True,
                    effect,
                )
                assert (original, report) == (
                    thread,
                    Update(
                        f"{evidence.operation} · Decision {decision}. Worker receipt confirmed. File effect {effect}."
                    ),
                )
                if approve:
                    assert target.read_bytes() == b"hello\n"
                    target.unlink()
                else:
                    assert not target.exists()
                logger.info(
                    "remote %s verified modes=%s operation=%s",
                    effect,
                    modes,
                    evidence.operation,
                )
            result = await team.manager.messages.get()
            assert result.kind == Kind.RESULT and result.task_id == opening.task_id
            await team.manager.reply(opening, Kind.RESULT, "checked")
            await team.post(thread, Update("checked"))
            team.chat.incoming.put_nowait(None)


def native_manager(mesh: Mesh, chat: LocalChat, config: HarnessConfig) -> Manager:
    profile = HarnessProfile(
        harness="codex", configure=lambda _: config, accepts=lambda _: False
    )
    return Manager(
        mesh,
        chat,
        "owner",
        config,
        profiles={"test": profile},
        workers=frozenset({"worker"}),
    )


async def run(modes: tuple[bool, bool] | None = None) -> None:
    binary = shutil.which("codex")
    if not binary:
        raise ValueError("Install Codex to qualify native approvals")
    app = web.Application()
    script = Provider(
        send("update"),
        file_change,
        None,
        file_change,
        file_change,
        send("result"),
        None,
    )
    if modes:
        script = Provider(file_change, file_change, file_change, send("result"), None)
    app.router.add_post("/responses", script.responses)
    with TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        async with (
            TestServer(app, port=ANY_FREE_PORT) as provider,
            open_mesh(pinned()) as mesh,
        ):
            config = HarnessConfig(
                executable=Path(binary),
                shim=Path(shim_parameters(root).command),
                role="test",
                state_dir=root / "state",
                workspace=root / "work",
                env={},
                native_approvals=True,
            )
            home = config.state_dir / "home" / ".codex"
            home.mkdir(parents=True)
            (home / "config.toml").write_text(
                f'model_provider="localtest"\nmodel="gpt-5.4"\n[model_providers.localtest]\nname="test"\nbase_url="{str(provider.make_url("/")).rstrip("/")}"\nwire_api="responses"\n'
            )
            if modes:
                await remote_exercise(root, config, modes)
                return
            chat = LocalChat()
            host = native_manager(mesh, chat, config)
            async with asyncio.TaskGroup() as group, asyncio.timeout(30):
                group.create_task(host.run())
                await exercise(chat, config.workspace / "sample.txt")


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    logger.setLevel(logging.INFO)
    asyncio.run(run())
