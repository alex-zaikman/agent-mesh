"""Drive the optional Slack SDK through its HTTP and WebSocket boundaries."""

from __future__ import annotations

from decimal import Decimal

import pytest
from slack_sdk.errors import SlackApiError

from agentmesh.steering.chat import Approval, Decision, Reply, Request, Update
from agentmesh.steering.slack import Slack
from tests.toolkit.slack import SlackPeer


class TestSlack:
    @pytest.mark.parametrize(
        ("action", "approved"), [("approve_once", True), ("deny", False)]
    )
    async def test_private_thread_and_exact_card(
        self, action: str, approved: bool
    ) -> None:
        peer = SlackPeer()
        async with peer.connect() as chat:
            await peer.message(user="stranger", channel="D2")
            await peer.message(subtype="message_changed")
            await peer.message(bot_id="other")
            await peer.message(channel_type="channel")
            await peer.message()
            thread = "10.000001"
            assert await anext(peer.inputs) == Request(
                "U", "T/id", thread, "work", Decimal(thread)
            )
            await peer.message(ts="11.000002", thread_ts=thread)
            assert await anext(peer.inputs) == Reply(
                "U", "T/id", thread, "work", Decimal("11.000002")
            )
            post = await chat.post(
                thread, Approval("Review <@U>", lambda: True, "opaque")
            )
            assert peer.posts[0]["thread_ts"] == thread
            assert peer.posts[0]["blocks"][0]["text"] == {
                "type": "plain_text",
                "text": "Review <@U>",
                "emoji": False,
            }
            await peer.click("11.000002", "opaque")
            await peer.click(post.id, "different")
            await peer.click(post.id, "opaque", "stranger")
            await peer.click(post.id, "opaque", action="unknown")
            await peer.click(post.id, "opaque", action=action)
            assert await anext(peer.inputs) == Decision(
                "U", thread, post.id, "opaque", approved
            )

    async def test_retry_only_on_rate_limit(self) -> None:
        peer = SlackPeer()
        peer.failures = [429, 500]
        async with peer.connect() as chat:
            await peer.message()
            with pytest.raises(SlackApiError) as error:
                await chat.post("10.000001", Update("working"))
            assert error.value.response.status_code == 500
            assert len(peer.posts) == 2
            assert peer.posts[0] == peer.posts[1]

    async def test_reconnect_retains_the_confirmed_card_and_dm(self) -> None:
        peer = SlackPeer()
        async with peer.connect() as chat:
            started = chat.started_at
            assert started <= peer.opened_at
            await peer.message()
            root = await anext(peer.inputs)
            card = await chat.post(
                root.thread, Approval("check", lambda: True, "opaque")
            )
            await chat.socket.connect_to_new_endpoint(force=True)
            peer.ws = await peer.sessions.get()
            assert chat.started_at == started
            await peer.message(channel="D2")
            await peer.click(card.id, "opaque")
            assert await anext(peer.inputs) == Decision(
                "U", root.thread, card.id, "opaque", True
            )

    async def test_missing_settings_are_rejected(self) -> None:
        with pytest.raises(ValueError, match="missing Slack installation settings"):
            Slack(
                app="",
                workspace="T",
                owner="U",
                app_token="app",
                bot_token="bot",
            )

    async def test_empty_text_is_dropped(self) -> None:
        peer = SlackPeer()
        async with peer.connect():
            await peer.message(text="   ")
            await peer.message()
            thread = "10.000001"
            assert await anext(peer.inputs) == Request(
                "U", "T/id", thread, "work", Decimal(thread)
            )

    async def test_long_result_uses_multiple_plain_sections(self) -> None:
        peer = SlackPeer()
        async with peer.connect() as chat:
            await peer.message()
            text = "y" * 3001
            await chat.post("10.000001", Update(text))
            assert [block["text"]["text"] for block in peer.posts[0]["blocks"]] == [
                text[:3000],
                text[3000:],
            ]
