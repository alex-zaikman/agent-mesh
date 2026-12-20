"""Serve a local Slack Web API and Socket Mode connection."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

from aiohttp import web
from aiohttp.test_utils import TestServer

from agentmesh.steering.chat import now
from agentmesh.steering.slack import Button, Slack
from tests.toolkit.ports import ANY_FREE_PORT


class SlackPeer:
    def __init__(self) -> None:
        self.sessions: asyncio.Queue[web.WebSocketResponse] = asyncio.Queue()
        self.acks: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self.posts: list[dict[str, Any]] = []
        self.delivered: asyncio.Queue[tuple[str, dict[str, Any]]] = asyncio.Queue()
        self.failures: list[int] = []
        app = web.Application()
        app.router.add_post("/apps.connections.open", self.open)
        app.router.add_post("/chat.postMessage", self.post)
        app.router.add_get("/socket", self.socket)
        self.server = TestServer(app, port=ANY_FREE_PORT)

    async def open(self, _: web.Request) -> web.Response:
        self.opened_at = now()
        return web.json_response(
            {"ok": True, "url": str(self.server.make_url("/socket").with_scheme("ws"))}
        )

    async def post(self, request: web.Request) -> web.Response:
        self.posts.append(await request.json())
        if self.failures:
            return web.json_response(
                {"ok": False, "error": "failure"},
                status=self.failures.pop(0),
                headers={"Retry-After": "1"},
            )
        stamp = f"{now():.9f}"
        self.delivered.put_nowait((stamp, self.posts[-1]))
        return web.json_response({"ok": True, "channel": "D1", "ts": stamp})

    async def card(self, thread: str, target: str) -> tuple[str, str]:
        stamp, post = await self.delivered.get()
        assert post["thread_ts"] == thread
        assert f"\nTarget: {target}\n" in post["text"]
        buttons = post["blocks"][-1]["elements"]
        tokens = {button["action_id"]: button["value"] for button in buttons}
        token = tokens[Button.APPROVE_ONCE]
        assert tokens == {Button.APPROVE_ONCE: token, Button.DENY: token}
        return stamp, token

    async def expect(self, thread: str, text: str) -> None:
        _, post = await self.delivered.get()
        assert (post["thread_ts"], post["text"]) == (thread, text)

    async def socket(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.sessions.put_nowait(ws)
        async for message in ws:
            self.acks.put_nowait(message.json())
        return ws

    def client(self) -> Slack:
        return Slack(
            app="A",
            workspace="T",
            owner="U",
            app_token="app",
            bot_token="bot",
            api_url=str(self.server.make_url("/")),
        )

    @asynccontextmanager
    async def connect(self) -> AsyncGenerator[Slack]:
        async with asyncio.timeout(12), self.server, self.client() as chat:
            self.ws = await self.sessions.get()
            self.inputs = chat.inputs()
            yield chat

    async def emit(self, kind: str, **payload: Any) -> None:
        await self.ws.send_json(
            {
                "envelope_id": "env",
                "type": kind,
                "payload": {"api_app_id": "A", **payload},
            }
        )
        assert await self.acks.get() == {"envelope_id": "env"}

    async def message(self, *, event_id: str = "id", **fields: Any) -> None:
        await self.emit(
            "events_api",
            team_id="T",
            event_id=event_id,
            event={
                "channel": "D1",
                "channel_type": "im",
                "ts": "10.000001",
                "type": "message",
                "user": "U",
                "text": "work",
                **fields,
            },
        )

    async def click(
        self,
        card: str,
        value: str,
        actor: str = "U",
        *,
        action: str = Button.APPROVE_ONCE,
    ) -> None:
        await self.emit(
            "interactive",
            type="block_actions",
            team={"id": "T"},
            user={"id": actor},
            container={"channel_id": "D1", "message_ts": card},
            actions=[{"action_id": action, "value": value}],
        )
