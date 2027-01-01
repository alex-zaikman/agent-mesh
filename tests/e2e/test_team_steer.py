"""A declared local team answers an owner chat through steer."""

from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path
from time import time

import pytest

from tachles import AskError, Team, ask, codex
from tachles.contract.conversation import Budget
from tachles.runtimes.harness.codex import Codex
from tachles.sidecar.notices import NO_REPLY, NoticeKind
from tachles.spawner.declare import (
    ALREADY_WORKING,
    FRESHNESS,
    FUTURE_SKEW,
    INTAKE_FULL,
    MAX_EVENTS,
    REPLY_NOT_APPLIED,
)
from tachles.steering.chat import Request, Update, now
from tachles.steering.slack import MAX_TEXT, OVERSIZE
from tests.toolkit.chat import LocalChat
from tests.toolkit.clock import EpochClock
from tests.toolkit.handlers import Hold
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.slack import SlackPeer


def team_ask_graph() -> Team:
    team = Team("factory")

    @team.entry
    @team.agent(peers=["developer", "reviewer"])
    async def lead(task: str) -> str:
        written = await ask("developer", task)
        return await ask("reviewer", written)

    @team.agent(peers=["lead", "reviewer"])
    async def developer(task: str) -> str:
        return task[::-1]

    @team.agent(peers=["lead", "developer"])
    async def reviewer(task: str) -> str:
        return f"ok: {task}"

    return team


def echo_team() -> Team:
    team = Team("echo")

    @team.agent()
    async def echo_agent(task: str) -> str:
        return task

    return team


def scripted_clis(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *commands: str
) -> None:
    clients = Harnesses(tmp_path)
    monkeypatch.setenv(
        "PATH", clients.path_with(**{command: clients.binary for command in commands})
    )


async def live_dm(peer: SlackPeer, text: str, event_id: str) -> str:
    thread = f"{peer.opened_at:.9f}"
    await peer.message(event_id=event_id, ts=thread, text=text)
    return thread


async def _ask_when_idle(team: Team, text: str) -> str:
    while True:
        try:
            return await team.ask(text)
        except AskError as error:
            if "already running" not in str(error):
                raise
            await asyncio.sleep(0)


class TestTeamSteer:
    async def test_owner_dm_posts_the_reviewed_reply(
        self, managed_broker: Path
    ) -> None:
        team = team_ask_graph()
        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                thread = await live_dm(peer, "reverse a string", "one")
                await peer.expect(thread, "ok: gnirts a esrever")
            finally:
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_harness_entry_posts_the_scripted_reply(
        self, managed_broker: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        scripted_clis(tmp_path, monkeypatch, Codex.command)
        team = Team("echo")
        team.add("echo", codex("reverse"))
        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                thread = await live_dm(peer, "drawer", "harness")
                await peer.expect(thread, "reward")
            finally:
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_handler_raise_posts_the_error_and_a_later_dm_works(
        self, managed_broker: Path
    ) -> None:
        team = Team("factory")
        calls = {"n": 0}

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            return await ask("developer", task)

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("handler bug")
            return task[::-1]

        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                failed = await live_dm(peer, "drawer", "fail")
                _, post = await peer.delivered.get()
                assert post["thread_ts"] == failed
                assert "developer" in post["text"]
                assert "turn_failed" in post["text"]
                recovered = f"{now():.9f}"
                await peer.message(event_id="ok", ts=recovered, text="drawer")
                await peer.expect(recovered, "reward")
            finally:
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_explicit_grants_without_delegates_post_grant(
        self, managed_broker: Path
    ) -> None:
        team = Team("factory", grants="explicit")

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            return await ask("developer", task)

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            return task[::-1]

        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                thread = await live_dm(peer, "drawer", "grant")
                _, post = await peer.delivered.get()
                assert post["thread_ts"] == thread
                assert "grant" in post["text"]
            finally:
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_none_return_posts_no_reply(self, managed_broker: Path) -> None:
        team = Team("echo")

        @team.agent()
        async def silent(_task: str) -> None:
            return None

        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                thread = await live_dm(peer, "hello", "silent")
                await peer.expect(
                    thread, f"silent {NoticeKind.TURN_FAILED} ({NO_REPLY})"
                )
            finally:
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_held_entry_posts_timeout_after_the_default_budget(
        self, managed_broker: Path
    ) -> None:
        clock = EpochClock(time())
        team = Team("echo", clock=clock)
        held = Hold[str]()

        @team.agent()
        async def slow(task: str) -> str:
            await held(task)
            return task

        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                thread = await live_dm(peer, "hello", "slow")
                await held.entered.wait()
                clock.advance(Budget().timeout)
                await peer.expect(thread, "timeout waiting for entry")
            finally:
                held.release.set()
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_missing_broker_raises_before_intake(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        team = echo_team()
        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            with pytest.raises(AskError, match="tachles setup"):
                await team.steer(chat, owner=chat.owner)
            assert peer.posts == []

    async def test_overlapping_dm_posts_already_working(
        self, managed_broker: Path
    ) -> None:
        team = Team("echo")
        held = Hold[str]()

        @team.agent()
        async def echo_agent(task: str) -> str:
            await held(task)
            return task

        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                first = await live_dm(peer, "one", "first")
                await held.entered.wait()
                second = f"{now():.9f}"
                await peer.message(event_id="second", ts=second, text="two")
                await peer.expect(second, ALREADY_WORKING)
                held.release.set()
                await peer.expect(first, "one")
            finally:
                held.release.set()
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_slack_dm_during_host_ask_posts_already_working(
        self, managed_broker: Path
    ) -> None:
        team = Team("echo")
        held = Hold[str]()

        @team.agent()
        async def echo_agent(task: str) -> str:
            await held(task)
            return task

        peer = SlackPeer()
        asking = asyncio.create_task(team.ask("host"))
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                await held.entered.wait()
                thread = await live_dm(peer, "slack", "during-host")
                await peer.expect(thread, ALREADY_WORKING)
                held.release.set()
                assert await asking == "host"
            finally:
                held.release.set()
                if not asking.done():
                    asking.cancel()
                    await asyncio.gather(asking, return_exceptions=True)
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_host_ask_after_slack_dm_is_accepted_raises(
        self, managed_broker: Path
    ) -> None:
        team = Team("echo")
        held = Hold[str]()

        @team.agent()
        async def echo_agent(task: str) -> str:
            await held(task)
            return task

        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                first = await live_dm(peer, "one", "accepted")
                second = f"{now():.9f}"
                await peer.message(event_id="busy", ts=second, text="two")
                await peer.expect(second, ALREADY_WORKING)
                with pytest.raises(AskError, match="already running"):
                    await team.ask("host")
                held.release.set()
                await peer.expect(first, "one")
            finally:
                held.release.set()
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_thread_reply_is_not_applied(self, managed_broker: Path) -> None:
        team = echo_team()
        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                thread = await live_dm(peer, "hello", "root")
                await peer.expect(thread, "hello")
                reply_ts = f"{now():.9f}"
                await peer.message(
                    event_id="reply",
                    ts=reply_ts,
                    thread_ts=thread,
                    text="again",
                )
                await peer.expect(thread, REPLY_NOT_APPLIED)
                later = f"{now():.9f}"
                await peer.message(event_id="later", ts=later, text="next")
                await peer.expect(later, "next")
            finally:
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_duplicate_event_id_does_not_post_again(
        self, managed_broker: Path
    ) -> None:
        team = echo_team()
        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                thread = await live_dm(peer, "hello", "same")
                await peer.expect(thread, "hello")
                await peer.message(event_id="same", ts=thread, text="hello")
                later = f"{now():.9f}"
                await peer.message(event_id="next", ts=later, text="again")
                await peer.expect(later, "again")
                assert [post["text"] for post in peer.posts] == ["hello", "again"]
            finally:
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_non_owner_and_empty_text_are_ignored(
        self, managed_broker: Path
    ) -> None:
        team = echo_team()
        chat = LocalChat()
        steering = asyncio.create_task(team.steer(chat, owner="owner"))
        try:
            chat.send("secret", actor="stranger")
            chat.send("   ")
            event = chat.send("hello")
            thread, message, _post = await chat.posts.get()
            assert (thread, message) == (event.thread, Update("hello"))
        finally:
            chat.incoming.put_nowait(None)
            await steering
            await team.close()

    async def test_owner_mismatch_raises_before_intake(
        self, managed_broker: Path
    ) -> None:
        team = echo_team()
        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            with pytest.raises(AskError, match="does not match"):
                await team.steer(chat, owner="other")
            assert peer.posts == []

    async def test_missing_entry_raises_before_intake(
        self, managed_broker: Path
    ) -> None:
        team = Team("factory")

        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            return task

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            return task

        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            with pytest.raises(AskError, match="entry"):
                await team.steer(chat, owner=chat.owner)
            assert peer.posts == []

    async def test_host_ask_while_steer_is_idle_returns_the_reply(
        self, managed_broker: Path
    ) -> None:
        team = echo_team()
        chat = LocalChat()
        steering = asyncio.create_task(team.steer(chat, owner="owner"))
        try:
            ready = chat.send("ready")
            thread, message, _post = await chat.posts.get()
            assert (thread, message) == (ready.thread, Update("ready"))
            assert await team.ask("hello") == "hello"
        finally:
            chat.incoming.put_nowait(None)
            await steering
            await team.close()

    async def test_cancel_leaves_the_mesh_and_skips_the_in_flight_reply(
        self, managed_broker: Path
    ) -> None:
        team = Team("echo")
        held = Hold[str]()

        @team.agent()
        async def echo_agent(task: str) -> str:
            await held(task)
            return task

        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                await live_dm(peer, "one", "held")
                await held.entered.wait()
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                with pytest.raises(AskError, match="already running"):
                    await team.ask("two")
                held.release.set()
                await held.finished.wait()
                reply = await _ask_when_idle(team, "two")
                assert reply == "two"
                assert peer.posts == []
                later = asyncio.create_task(team.steer(chat, owner=chat.owner))
                thread = f"{now():.9f}"
                await peer.message(event_id="after", ts=thread, text="three")
                await peer.expect(thread, "three")
                later.cancel()
                await asyncio.gather(later, return_exceptions=True)
            finally:
                held.release.set()
                await team.close()

    async def test_slack_dm_after_cancel_waits_for_a_later_steer(
        self, managed_broker: Path
    ) -> None:
        team = echo_team()
        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                thread = await live_dm(peer, "one", "first")
                await peer.expect(thread, "one")
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                waiting = f"{now():.9f}"
                await peer.message(event_id="queued", ts=waiting, text="two")
                later = asyncio.create_task(team.steer(chat, owner=chat.owner))
                await peer.expect(waiting, "two")
                later.cancel()
                await asyncio.gather(later, return_exceptions=True)
            finally:
                await team.close()

    async def test_local_chat_end_leaves_the_mesh_and_skips_the_reply(
        self, managed_broker: Path
    ) -> None:
        team = Team("echo")
        held = Hold[str]()

        @team.agent()
        async def echo_agent(task: str) -> str:
            await held(task)
            return task

        chat = LocalChat()
        steering = asyncio.create_task(team.steer(chat, owner="owner"))
        try:
            chat.send("one")
            await held.entered.wait()
            chat.incoming.put_nowait(None)
            await steering
            assert chat.posts.empty()
            held.release.set()
            await held.finished.wait()
            reply = await _ask_when_idle(team, "two")
            assert reply == "two"
        finally:
            held.release.set()
            await team.close()

    async def test_close_stops_the_mesh_without_waiting_for_the_entry_reply(
        self, managed_broker: Path
    ) -> None:
        team = Team("echo")
        held = Hold[str]()

        @team.agent()
        async def echo_agent(task: str) -> str:
            await held(task)
            return task

        chat = LocalChat()

        async def steer() -> None:
            async with team:
                await team.steer(chat, owner="owner")

        steering = asyncio.create_task(steer())
        try:
            chat.send("one")
            await held.entered.wait()
            await team.close()
            with pytest.raises(asyncio.CancelledError):
                await steering
            held.release.set()
            assert await team.ask("two") == "two"
        finally:
            held.release.set()
            await team.close()

    async def test_second_steer_raises(self, managed_broker: Path) -> None:
        team = echo_team()
        chat = LocalChat()
        steering = asyncio.create_task(team.steer(chat, owner="owner"))
        try:
            ready = chat.send("ready")
            thread, message, _post = await chat.posts.get()
            assert (thread, message) == (ready.thread, Update("ready"))
            with pytest.raises(AskError, match="steer is already running"):
                await team.steer(chat, owner="owner")
        finally:
            chat.incoming.put_nowait(None)
            await steering
            await team.close()

    async def test_oversize_reply_posts_the_slack_limit_sentence(
        self, managed_broker: Path
    ) -> None:
        team = Team("echo")
        calls = {"n": 0}

        @team.agent()
        async def echo_agent(task: str) -> str:
            calls["n"] += 1
            if calls["n"] == 1:
                return "x" * (MAX_TEXT + 1)
            return task

        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                thread = await live_dm(peer, "hello", "long")
                await peer.expect(thread, OVERSIZE)
                assert calls["n"] == 1
                later = f"{now():.9f}"
                await peer.message(event_id="short", ts=later, text="ok")
                await peer.expect(later, "ok")
                assert calls["n"] == 2
            finally:
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_default_slack_ts_is_ignored(self, managed_broker: Path) -> None:
        team = echo_team()
        peer = SlackPeer()
        async with peer.server, peer.client() as chat:
            peer.ws = await peer.sessions.get()
            steering = asyncio.create_task(team.steer(chat, owner=chat.owner))
            try:
                await peer.message()
                thread = await live_dm(peer, "hello", "fresh")
                await peer.expect(thread, "hello")
                assert [post["text"] for post in peer.posts] == ["hello"]
            finally:
                steering.cancel()
                await asyncio.gather(steering, return_exceptions=True)
                await team.close()

    async def test_local_chat_events_outside_the_intake_window_are_ignored(
        self, managed_broker: Path
    ) -> None:
        team = echo_team()
        chat = LocalChat()
        chat.started_at = now() - Decimal(FRESHNESS + 10)
        steering = asyncio.create_task(team.steer(chat, owner="owner"))
        try:
            stamp = now()
            chat.incoming.put_nowait(
                Request("owner", "early", "early", "early", chat.started_at - 1)
            )
            chat.incoming.put_nowait(
                Request(
                    "owner",
                    "stale",
                    "stale",
                    "stale",
                    stamp - Decimal(FRESHNESS + 1),
                )
            )
            chat.incoming.put_nowait(
                Request(
                    "owner",
                    "future",
                    "future",
                    "future",
                    stamp + Decimal(FUTURE_SKEW + 1),
                )
            )
            event = chat.send("hello")
            thread, message, _post = await chat.posts.get()
            assert (thread, message) == (event.thread, Update("hello"))
        finally:
            chat.incoming.put_nowait(None)
            await steering
            await team.close()

    async def test_full_intake_posts_try_later(self, managed_broker: Path) -> None:
        team = Team("echo")
        held = Hold[str]()

        @team.agent()
        async def echo_agent(task: str) -> str:
            await held(task)
            return task

        chat = LocalChat()
        steering = asyncio.create_task(team.steer(chat, owner="owner"))
        try:
            first = chat.send("one")
            await held.entered.wait()
            for _ in range(MAX_EVENTS - 1):
                busy = chat.send("busy")
                thread, message, _post = await chat.posts.get()
                assert (thread, message) == (busy.thread, Update(ALREADY_WORKING))
            full = chat.send("full")
            thread, message, _post = await chat.posts.get()
            assert (thread, message) == (full.thread, Update(INTAKE_FULL))
            held.release.set()
            thread, message, _post = await chat.posts.get()
            assert (thread, message) == (first.thread, Update("one"))
        finally:
            held.release.set()
            chat.incoming.put_nowait(None)
            await steering
            await team.close()
