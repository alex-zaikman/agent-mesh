"""Receive owner DMs and button actions through one Slack Socket Mode installation."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator
from decimal import Decimal
from enum import StrEnum
from itertools import count
from typing import Any, Self

from slack_sdk.errors import SlackApiError
from slack_sdk.socket_mode.aiohttp import SocketModeClient
from slack_sdk.socket_mode.async_client import AsyncBaseSocketModeClient
from slack_sdk.socket_mode.request import SocketModeRequest
from slack_sdk.socket_mode.response import SocketModeResponse
from slack_sdk.web.async_client import AsyncWebClient

from agentmesh.contract.approval import MAX_PENDING
from agentmesh.steering.chat import (
    Approval,
    Decision,
    Input,
    Output,
    Post,
    Reply,
    Request,
    Update,
    now,
)

logger = logging.getLogger(__name__)
CAPACITY = 128
MAX_CARDS = 512
SECTION_SIZE = 3000
MAX_TEXT = 39000


class Button(StrEnum):
    APPROVE_ONCE = "approve_once"
    DENY = "deny"

    def render(self, token: str) -> dict[str, Any]:
        return {
            "type": "button",
            "text": {
                "type": "plain_text",
                "text": self.value.replace("_", " ").capitalize(),
            },
            "action_id": self.value,
            "value": token,
        }


def order(ts: str) -> Decimal:
    if not re.fullmatch(r"[0-9]{1,16}\.[0-9]{1,12}", ts):
        raise ValueError("invalid Slack timestamp")
    return Decimal(ts)


def blocks(message: Output) -> list[dict[str, Any]]:
    if not message.text.strip() or len(message.text) > (
        SECTION_SIZE if isinstance(message, Approval) else MAX_TEXT
    ):
        raise ValueError("message does not fit a Slack section")
    result: list[dict[str, Any]] = [
        {
            "type": "section",
            "text": {
                "type": "plain_text",
                "text": message.text[offset : offset + SECTION_SIZE],
                "emoji": False,
            },
        }
        for offset in range(0, len(message.text), SECTION_SIZE)
    ]
    if isinstance(message, Approval):
        result.append(
            {
                "type": "actions",
                "elements": [button.render(message.token) for button in Button],
            }
        )
    return result


class Slack:
    def __init__(
        self,
        *,
        app: str,
        workspace: str,
        owner: str,
        app_token: str,
        bot_token: str,
        api_url: str = "https://slack.com/api/",
    ) -> None:
        if not all(
            value.strip() for value in (app, workspace, owner, app_token, bot_token)
        ):
            raise ValueError("missing Slack installation settings")
        self.app, self.workspace, self.owner = app, workspace, owner
        self.channel: str | None = None
        self.cards: dict[str, tuple[str, str]] = {}
        self.web = AsyncWebClient(token=bot_token, base_url=api_url, retry_handlers=[])
        self.app_token = app_token
        self.queue: asyncio.PriorityQueue[tuple[int, int, Input]] = (
            asyncio.PriorityQueue(CAPACITY + MAX_PENDING)
        )
        self.sequence = count()
        self.lock = asyncio.Lock()
        self.next_post = 0.0

    async def __aenter__(self) -> Self:
        self.started_at = now()
        self.socket = SocketModeClient(app_token=self.app_token, web_client=self.web)
        self.socket.socket_mode_request_listeners.append(self._receive)
        try:
            async with asyncio.timeout(30):
                await self.socket.connect()
        except BaseException:
            await self.socket.close()
            raise
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.socket.close()

    async def inputs(self) -> AsyncIterator[Input]:
        while True:
            _, _, event = await self.queue.get()
            yield event

    async def _receive(
        self, client: AsyncBaseSocketModeClient, request: SocketModeRequest
    ) -> None:
        try:
            event = self._parse(request)
            if event:
                priority = 0 if isinstance(event, Decision) else 1
                if self.queue.full() or priority and self.queue.qsize() >= CAPACITY:
                    logger.warning("owner intake full")
                    return
                self.queue.put_nowait((priority, next(self.sequence), event))
        except KeyError, TypeError, ValueError, AttributeError:
            logger.warning("invalid Slack payload")
        finally:
            try:
                async with asyncio.timeout(2):
                    await client.send_socket_mode_response(
                        SocketModeResponse(envelope_id=request.envelope_id)
                    )
            except Exception:  # noqa: BLE001 - the host deduplicates redelivery
                logger.warning("Slack acknowledgement unconfirmed")

    def _parse(self, request: SocketModeRequest) -> Input | None:
        body = request.payload
        if body.get("api_app_id") != self.app or body.get("is_enterprise_install"):
            return None
        match request.type:
            case "events_api" if body.get("team_id") == self.workspace:
                return self._message(body)
            case "interactive" if body.get("type") == "block_actions":
                return self._decision(body)
            case _:
                return None

    def _message(self, body: dict[str, Any]) -> Request | Reply | None:
        event_id = body.get("event_id")
        if not isinstance(event_id, str) or not event_id:
            return None
        if any(
            auth.get("is_enterprise_install") for auth in body.get("authorizations", [])
        ):
            return None
        event = body["event"]
        match event:
            case {
                "type": "message",
                "channel_type": "im",
                "channel": str(channel),
                "user": user,
                "text": str(text),
                "ts": ts,
            } if user == self.owner:
                if event.get("subtype") or event.get("bot_id") or not text.strip():
                    return None
            case _:
                return None
        if not channel.startswith("D") or self.channel not in (None, channel):
            return None
        root = event.get("thread_ts", ts)
        order(root)
        stamp = order(ts)
        self.channel = channel
        kind = Request if root == ts else Reply
        return kind(self.owner, f"{self.workspace}/{event_id}", root, text, stamp)

    def _decision(self, body: dict[str, Any]) -> Decision | None:
        container = body["container"]
        if (
            body["team"]["id"] != self.workspace
            or body["user"]["id"] != self.owner
            or not self.channel
            or container["channel_id"] != self.channel
            or len(body["actions"]) != 1
        ):
            return None
        action = body["actions"][0]
        card = container["message_ts"]
        binding = self.cards.get(card)
        if (
            not binding
            or action["action_id"] not in Button
            or action["value"] != binding[1]
        ):
            return None
        return Decision(
            self.owner,
            binding[0],
            card,
            binding[1],
            action["action_id"] == Button.APPROVE_ONCE,
        )

    async def post(self, thread: str, message: Output) -> Post:
        channel = self.channel
        if not channel:
            raise ValueError("no verified private channel")
        if not isinstance(message, Approval) and len(message.text) > MAX_TEXT:
            await self.post(
                thread,
                Update(
                    "Manager output exceeds Slack limits. Ask for a shorter response in a new DM."
                ),
            )
            raise ValueError("oversize Slack message")
        content = blocks(message)
        loop = asyncio.get_running_loop()
        async with self.lock:
            while True:
                if self.next_post > loop.time():
                    await asyncio.sleep(self.next_post - loop.time())
                if isinstance(message, Approval) and not message.live():
                    raise ValueError("expired card")
                self.next_post = loop.time() + 1
                try:
                    response = await self.web.chat_postMessage(
                        channel=channel,
                        thread_ts=thread,
                        text=message.text,
                        blocks=content,
                        mrkdwn=False,
                        link_names=False,
                        parse="none",
                        unfurl_links=False,
                        unfurl_media=False,
                    )
                    break
                except SlackApiError as error:
                    if error.response.status_code != 429:
                        raise
                    self.next_post = loop.time() + max(
                        1, int(error.response.headers["Retry-After"])
                    )
            if not response["ok"] or response["channel"] != channel:
                raise ValueError("unconfirmed Slack post")
            ts = response["ts"]
            if not isinstance(ts, str):
                raise TypeError("missing Slack timestamp")
            post = Post(ts, order(ts))
            if isinstance(message, Approval):
                if len(self.cards) >= MAX_CARDS:
                    self.cards.pop(next(iter(self.cards)))
                self.cards[ts] = (thread, message.token)
            return post
