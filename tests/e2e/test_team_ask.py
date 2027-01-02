"""A declared local team answers host and agent asks."""

from __future__ import annotations

import asyncio
import logging
import os
import subprocess
import sys
from pathlib import Path
from time import time

import pytest

from tachles import AskError, Team, ask
from tachles.contract.conversation import Budget
from tachles.sidecar.notices import NO_REPLY, NoticeKind
from tachles.spawner import presets
from tests.toolkit.clock import EpochClock
from tests.toolkit.handlers import Hold, wait_for_request


def team_ask_graph(*, transcript: bool = False) -> Team:
    team = Team("factory", transcript=transcript)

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


async def echo(task: str) -> str:
    return task


class TestTeamAsk:
    async def test_host_ask_returns_the_reviewed_reply(
        self, managed_broker: Path
    ) -> None:
        team = team_ask_graph()
        try:
            assert await team.ask("reverse a string") == "ok: gnirts a esrever"
        finally:
            await team.close()

    async def test_lead_ask_returns_the_developer_reply(
        self, managed_broker: Path
    ) -> None:
        team = Team("factory")
        seen: list[str] = []

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            written = await ask("developer", task)
            seen.append(written)
            return written

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            return task[::-1]

        try:
            assert await team.ask("drawer") == "reward"
            assert seen == ["reward"]
        finally:
            await team.close()

    async def test_transcript_includes_a_wait_consumed_result(
        self, managed_broker: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        team = team_ask_graph(transcript=True)
        try:
            await team.ask("reverse a string")
        finally:
            await team.close()
        printed = capsys.readouterr().out
        assert "developer → lead result gnirts a esrever" in printed
        assert "reviewer → lead result ok: gnirts a esrever" in printed

    async def test_ask_of_a_non_entry_raises_and_starts_no_task(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        team = team_ask_graph()
        with pytest.raises(AskError, match="entry"):
            await team.ask("reverse a string", to="developer")

    async def test_unconnected_ask_names_permission(self, managed_broker: Path) -> None:
        team = Team("factory")

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            return await ask("reviewer", task)

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            return task

        @team.agent()
        async def reviewer(task: str) -> str:
            return task

        try:
            with pytest.raises(AskError, match="permission"):
                await team.ask("reverse a string")
        finally:
            await team.close()

    async def test_explicit_grants_without_delegates_name_grant(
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

        try:
            with pytest.raises(AskError, match="grant"):
                await team.ask("drawer")
        finally:
            await team.close()

    async def test_explicit_grants_with_delegates_complete(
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

        try:
            reply = await team.ask(
                "drawer",
                delegates={"lead": presets.request_reply()},
            )
            assert reply == "reward"
        finally:
            await team.close()

    async def test_handler_failure_names_the_agent_and_turn_failed(
        self, managed_broker: Path
    ) -> None:
        team = Team("factory")

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            return await ask("developer", task)

        @team.agent(peers=["lead"])
        async def developer(_task: str) -> str:
            raise RuntimeError("handler bug")

        try:
            with pytest.raises(AskError, match="developer") as failed:
                await team.ask("drawer")
            assert "turn_failed" in str(failed.value)
        finally:
            await team.close()

    async def test_waiting_ask_names_the_agent_and_turn_failed(
        self, managed_broker: Path
    ) -> None:
        team = Team("factory")
        waiting: list[str] = []

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            try:
                return await ask("developer", task)
            except AskError as error:
                waiting.append(str(error))
                raise

        @team.agent(peers=["lead"])
        async def developer(_task: str) -> str:
            raise RuntimeError("handler bug")

        try:
            with pytest.raises(AskError):
                await team.ask("drawer")
            assert waiting == ["developer turn_failed (RuntimeError)"]
        finally:
            await team.close()

    async def test_host_ask_succeeds_after_a_handler_failure(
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

        try:
            with pytest.raises(AskError, match="turn_failed"):
                await team.ask("drawer")
            assert await team.ask("drawer") == "reward"
        finally:
            await team.close()

    async def test_held_peer_with_open_budget_names_timeout(
        self, managed_broker: Path
    ) -> None:
        clock = EpochClock(time())
        team = Team("factory", clock=clock)
        held = Hold[str]()

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            return await ask("developer", task)

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            await held(task)
            return task[::-1]

        asking = asyncio.create_task(team.ask("drawer", budget=Budget(timeout=1)))
        try:
            await held.entered.wait()
            clock.advance(1)
            with pytest.raises(AskError, match="timeout"):
                await asking
        finally:
            held.release.set()
            if not asking.done():
                asking.cancel()
                await asyncio.gather(asking, return_exceptions=True)
            await team.close()

    async def test_short_budget_does_not_cap_a_later_default_ask(
        self, managed_broker: Path
    ) -> None:
        clock = EpochClock(time())
        team = Team("echo", clock=clock)
        first = Hold[str]()
        second = Hold[str]()
        calls = {"n": 0}

        @team.agent()
        async def echo_agent(task: str) -> str:
            calls["n"] += 1
            held = first if calls["n"] == 1 else second
            await held(task)
            return task

        first_asking: asyncio.Task[str] | None = None
        asking: asyncio.Task[str] | None = None
        try:
            first_asking = asyncio.create_task(
                team.ask("slow", budget=Budget(timeout=1))
            )
            await first.entered.wait()
            clock.advance(1)
            with pytest.raises(AskError, match="timeout"):
                await first_asking
            first.release.set()
            await first.finished.wait()
            asking = asyncio.create_task(team.ask("slow"))
            await second.entered.wait()
            clock.advance(2)
            done, _pending = await asyncio.wait({asking}, timeout=0)
            assert asking not in done
            second.release.set()
            assert await asking == "slow"
        finally:
            first.release.set()
            second.release.set()
            if first_asking is not None and not first_asking.done():
                first_asking.cancel()
                await asyncio.gather(first_asking, return_exceptions=True)
            if asking is not None and not asking.done():
                asking.cancel()
                await asyncio.gather(asking, return_exceptions=True)
            await team.close()

    @pytest.mark.parametrize(
        ("budget", "code"),
        [
            (Budget(turns=1), "turns"),
            (Budget(hops=1), "hops"),
        ],
    )
    async def test_exhausted_budget_names_the_code(
        self, managed_broker: Path, budget: Budget, code: str
    ) -> None:
        team = team_ask_graph()
        try:
            with pytest.raises(AskError, match=code):
                await team.ask("reverse a string", budget=budget)
        finally:
            await team.close()

    async def test_expired_budget_names_expired(self, managed_broker: Path) -> None:
        clock = EpochClock(time())
        team = Team("factory", clock=clock)

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            clock.advance(1)
            return await ask("developer", task)

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            return task[::-1]

        try:
            with pytest.raises(AskError, match="expired"):
                await team.ask("drawer", budget=Budget(timeout=1))
        finally:
            await team.close()

    async def test_second_inbox_delivery_claimed_during_ask_is_handled_after_the_turn(
        self, managed_broker: Path
    ) -> None:
        team = Team("factory")
        held = Hold[str]()
        handled: list[str] = []
        entered = asyncio.Event()
        later_handled = asyncio.Event()

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            handled.append(task)
            if task == "drawer":
                entered.set()
                return await ask("developer", task)
            later_handled.set()
            return task

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            await held(task)
            return task[::-1]

        asking = asyncio.create_task(team.ask("drawer"))
        try:
            await entered.wait()
            await team.place("later")
            held.release.set()
            await asking
            await later_handled.wait()
            assert handled == ["drawer", "later"]
        finally:
            held.release.set()
            if not asking.done():
                asking.cancel()
                await asyncio.gather(asking, return_exceptions=True)
            await team.close()

    async def test_claims_during_a_claimed_wait_run_in_order_after_an_ask_error(
        self,
        managed_broker: Path,
        capsys: pytest.CaptureFixture[str],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        team = Team("factory", transcript=True)
        first, second = Hold[str](), Hold[str]()
        handled: list[str] = []

        @team.entry
        @team.agent(peers=["busy"])
        async def lead(task: str) -> str:
            handled.append(task)
            if task in ("first", "second"):
                return await ask("busy", task)
            if task == "failure":
                raise AskError("private detail")
            return task

        @team.agent(peers=["lead"])
        async def busy(task: str) -> str:
            hold = first if task == "first" else second
            await hold(task)
            return task

        async with team, asyncio.TaskGroup() as group:
            await team.place("first")
            await first.entered.wait()
            await team.place("second")
            await wait_for_request(capsys, "lead", "second")
            await team.place("failure")
            await wait_for_request(capsys, "lead", "failure")
            first.release.set()
            await second.entered.wait()
            reply = group.create_task(team.ask("third"))
            await wait_for_request(capsys, "lead", "third")
            second.release.set()
            assert await reply == "third"

        assert handled == ["first", "second", "failure", "third"]
        assert caplog.record_tuples == [
            (
                "tachles.spawner.declare",
                logging.WARNING,
                "Claimed handler failed (AskError)",
            )
        ]

    async def test_lone_agent_answers_without_an_entry(
        self, managed_broker: Path
    ) -> None:
        team = Team("echo")

        @team.agent()
        async def echo_agent(task: str) -> str:
            return task

        try:
            assert await team.ask("hello") == "hello"
        finally:
            await team.close()

    async def test_several_agents_without_an_entry_fail_at_start(self) -> None:
        team = Team("factory")

        @team.agent(peers=["developer"])
        async def lead(task: str) -> str:
            return task

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            return task

        with pytest.raises(AskError, match="entry"):
            await team.ask("drawer")

    async def test_ask_outside_a_turn_names_the_rule(self) -> None:
        with pytest.raises(AskError, match="turn"):
            await ask("developer", "drawer")

    async def test_duplicate_agent_name_fails_at_start(self) -> None:
        team = Team("factory")
        team.add("lead", echo, peers=["developer"])
        team.add("lead", echo, peers=["developer"])
        team.add("developer", echo, peers=["lead"])
        team.entry("lead")
        with pytest.raises(AskError, match="duplicate"):
            await team.ask("drawer")

    async def test_unknown_peer_fails_at_start(self) -> None:
        team = Team("factory")
        team.add("lead", echo, peers=["missing"])
        team.entry("lead")
        with pytest.raises(AskError, match="unknown"):
            await team.ask("drawer")

    async def test_reserved_owner_name_fails_at_start(self) -> None:
        team = Team("factory")
        team.add("owner", echo)
        with pytest.raises(AskError, match="owner"):
            await team.ask("drawer")

    async def test_missing_broker_names_setup(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        team = Team("echo")
        team.add("echo", echo)
        with pytest.raises(AskError, match="tachles setup"):
            await team.ask("hello")

    async def test_overlapping_host_ask_raises(self, managed_broker: Path) -> None:
        team = Team("factory")
        held = Hold[str]()

        async def lead(task: str) -> str:
            await held(task)
            return task

        team.entry("lead")
        team.add("lead", lead)

        first = asyncio.create_task(team.ask("one"))
        try:
            await held.entered.wait()
            with pytest.raises(AskError, match="already running"):
                await team.ask("two")
        finally:
            held.release.set()
            await first
            await team.close()

    async def test_none_names_the_agent_and_no_reply(
        self, managed_broker: Path
    ) -> None:
        team = Team("echo")

        @team.agent()
        async def silent(_task: str) -> None:
            return None

        try:
            with pytest.raises(AskError) as failed:
                await team.ask("hello")
            assert str(failed.value) == f"silent {NoticeKind.TURN_FAILED} ({NO_REPLY})"
        finally:
            await team.close()

    async def test_ask_without_a_reply_names_the_asker_and_no_reply(
        self, managed_broker: Path
    ) -> None:
        team = Team("factory")

        @team.entry
        @team.agent(peers=["developer"])
        async def lead(task: str) -> None:
            await ask("developer", task)

        @team.agent(peers=["lead"])
        async def developer(task: str) -> str:
            return task[::-1]

        try:
            with pytest.raises(AskError) as failed:
                await team.ask("drawer")
            assert str(failed.value) == f"lead {NoticeKind.TURN_FAILED} ({NO_REPLY})"
        finally:
            await team.close()

    async def test_process_exit_closes_a_running_team(
        self, managed_broker: Path, tmp_path: Path
    ) -> None:
        script = tmp_path / "exit_team.py"
        script.write_text(
            """\
import asyncio
from tachles import Team

team = Team("echo")

@team.agent()
async def echo(task: str) -> str:
    return task

async def main() -> None:
    print(await team.ask("hello"))

asyncio.run(main())
"""
        )
        result = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, str(script)],
            check=False,
            capture_output=True,
            text=True,
            env=os.environ.copy(),
        )
        assert result.returncode == 0
        assert result.stdout == "hello\n"
        assert result.stderr == ""

    async def test_non_string_return_names_the_type(self, managed_broker: Path) -> None:
        team = Team("echo")

        @team.agent()
        async def echo_agent(_task: str) -> str:
            return 1  # type: ignore[return-value]

        try:
            with pytest.raises(AskError, match="int"):
                await team.ask("hello")
        finally:
            await team.close()

    async def test_connect_peers_wires_an_ask_edge(self, managed_broker: Path) -> None:
        team = Team("factory")

        async def lead(task: str) -> str:
            return await ask("developer", task)

        async def developer(task: str) -> str:
            return task[::-1]

        team.add("lead", lead)
        team.add("developer", developer)
        team.connect(peers=["lead", "developer"])
        team.entry("lead")
        try:
            assert await team.ask("drawer") == "reward"
        finally:
            await team.close()

    def test_positional_peers_on_add_fail(self) -> None:
        team = Team("factory")
        with pytest.raises(TypeError):
            team.add("lead", echo, "developer")  # type: ignore[misc]

    def test_positional_peers_on_agent_fail(self) -> None:
        team = Team("factory")
        with pytest.raises(TypeError):
            team.agent("developer")  # type: ignore[misc]

    def test_positional_peers_on_connect_fail(self) -> None:
        team = Team("factory")
        with pytest.raises(TypeError):
            team.connect("lead", "developer")  # type: ignore[misc]

    def test_bare_string_peers_fail(self) -> None:
        team = Team("factory")
        with pytest.raises(AskError, match="peers"):
            team.add("lead", echo, peers="developer")  # type: ignore[arg-type]
