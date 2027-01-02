"""A MicroVM Team reports placement, key, asset, home reuse, and disk-build failures."""

from __future__ import annotations

import asyncio
import platform
import re
import signal
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from time import time

import pytest

from tachles import AskError, Team, ask, claude, codex, cursor, microvm
from tachles.contract.conversation import Budget
from tachles.contract.subjects import agent_subject
from tachles.sidecar.notices import NO_REPLY, NoticeKind
from tachles.spawner import ServerExited, UnresolvedAllocation
from tachles.spawner.manager import OWNER
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.clock import EpochClock, loop_clock
from tests.toolkit.handlers import Hold, wait_for_request
from tests.toolkit.processes import kill
from tests.toolkit.sandboxes import PeerPlacement, compute

PROVIDER_ENV = {"CODEX_API_KEY": "scripted", "ANTHROPIC_API_KEY": "scripted"}


def plant_assets(root: Path) -> None:
    assets = root / ".tools" / "m19"
    assets.mkdir(parents=True)
    for name in ("vfkit", "kernel", "harness-initrd"):
        (assets / name).write_bytes(b"dummy")


def apple_silicon() -> bool:
    return platform.system() == "Darwin" and platform.machine() == "arm64"


class TestTeamMicroVM:
    async def test_caller_timeout_precedes_guard_expiry(
        self, managed_broker: Path, tmp_path: Path
    ) -> None:
        task_clock = EpochClock(time())
        async with compute(tmp_path / "compute") as (peer, backend):
            peer.finish.clear()
            team = Team(
                "team",
                placement=PeerPlacement(backend),
                env=PROVIDER_ENV,
                clock=task_clock,
            )
            team.add("worker", codex("sample"))
            async with team:
                budget = Budget(timeout=5)
                with loop_clock() as guard_clock:
                    asking = asyncio.create_task(team.ask("hang", budget=budget))
                    await peer.started.get()
                    task_clock.advance(budget.timeout)
                    with pytest.raises(AskError, match="timeout waiting for entry"):
                        await asking
                    assert peer.deleted.empty()
                    guard_clock.advance(budget.timeout)
                    assert await peer.deleted.get() == await peer.created.get()
                peer.finish.set()
                assert await team.ask("again") == "again"

    async def test_nested_guest_interruption_reaches_host_while_another_turn_runs(
        self, managed_broker: Path, tmp_path: Path
    ) -> None:
        async with compute(tmp_path / "compute") as (peer, backend):
            peer.finish.clear()
            task_clock = EpochClock(time())
            team = Team(
                "team",
                placement=PeerPlacement(backend),
                env=PROVIDER_ENV,
                clock=task_clock,
            )
            held = Hold[str]()
            lead_free = asyncio.Event()

            @team.entry
            @team.agent(peers=["worker", "busy"])
            async def lead(target: str) -> str:
                try:
                    return await ask(target, target)
                finally:
                    lead_free.set()

            team.add("busy", held, peers=["lead"])
            team.add("worker", codex("sample"), peers=["lead"])
            async with team:
                try:
                    await team.place("busy")
                    await held.entered.wait()
                    # Expire the lead's wait while its Python peer remains active.
                    task_clock.advance(Budget().timeout)
                    await lead_free.wait()
                    budget = Budget(timeout=5)
                    with loop_clock() as clock:
                        asking = asyncio.create_task(team.ask("worker", budget=budget))
                        await peer.started.get()
                        clock.advance(budget.timeout)
                        with pytest.raises(AskError, match="worker turn_interrupted"):
                            await asking
                        assert not held.finished.is_set()
                        assert await peer.deleted.get() == await peer.created.get()
                finally:
                    held.release.set()
                peer.finish.set()
                assert await team.ask("worker") == "worker"

    @pytest.mark.parametrize(
        ("placed", "queued", "requested", "outcome"),
        [
            ("worker", (), "busy", nullcontext()),
            ("worker", ("failure",), "busy", nullcontext()),
            (
                "worker",
                (),
                "failure",
                pytest.raises(
                    AskError,
                    match=re.escape(f"lead {NoticeKind.TURN_FAILED} (RuntimeError)"),
                ),
            ),
            (
                "worker",
                (),
                "silent",
                pytest.raises(
                    AskError,
                    match=re.escape(f"lead {NoticeKind.TURN_FAILED} ({NO_REPLY})"),
                ),
            ),
            (
                "busy",
                (),
                "worker",
                pytest.raises(AskError, match=f"worker {NoticeKind.TURN_INTERRUPTED}"),
            ),
        ],
    )
    async def test_guest_interruption_only_affects_its_own_claimed_request(
        self,
        managed_broker: Path,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        placed: str,
        queued: tuple[str, ...],
        requested: str,
        outcome: AbstractContextManager,
    ) -> None:
        task_clock = EpochClock(time())
        budget = Budget(timeout=5)
        async with compute(tmp_path / "compute") as (peer, backend):
            peer.finish.clear()
            team = Team(
                "team",
                placement=PeerPlacement(backend),
                env=PROVIDER_ENV,
                clock=task_clock,
                transcript=True,
            )
            start = asyncio.Event()
            handled: list[str] = []
            held = Hold[str]()

            @team.entry
            @team.agent(peers=["worker", "busy"])
            async def lead(target: str) -> str | None:
                await start.wait()
                handled.append(target)
                if target == "failure":
                    raise RuntimeError("handler bug")
                if target == "silent":
                    return None
                return await ask(target, target)

            @team.agent(peers=["lead"])
            async def busy(text: str) -> str:
                await held(text)
                return text

            team.add("worker", codex("sample"), peers=["lead"])

            async def check_host() -> None:
                with outcome:
                    assert await team.ask(requested, budget=budget) == requested

            async with team, asyncio.TaskGroup() as group:
                with loop_clock() as clock:
                    await team.place(placed)
                    task_clock.advance(Budget().timeout - budget.timeout)
                    start.set()
                    for target in queued:
                        await team.place(target)
                        await wait_for_request(capsys, "lead", target)
                    group.create_task(check_host())
                    await wait_for_request(capsys, "lead", requested)
                    held.release.set()
                    await peer.started.get()
                    clock.advance(budget.timeout)
                    assert await peer.deleted.get() == await peer.created.get()

            assert handled == [placed, *queued, requested]

    async def test_placed_handler_observes_guest_interruption_without_a_host_ask(
        self, managed_broker: Path, tmp_path: Path
    ) -> None:
        task_clock = EpochClock(time())
        remaining = 5
        async with compute(tmp_path / "compute") as (peer, backend):
            peer.finish.clear()
            team = Team(
                "team",
                placement=PeerPlacement(backend),
                env=PROVIDER_ENV,
                clock=task_clock,
            )
            outcomes = asyncio.Queue()

            @team.entry
            @team.agent(peers=["worker"])
            async def lead(text: str) -> str:
                task_clock.advance(Budget().timeout - remaining)
                try:
                    return await ask("worker", text)
                except AskError as error:
                    outcomes.put_nowait(str(error))
                    return "handled"

            team.add("worker", codex("sample"), peers=["lead"])
            async with team:
                with loop_clock() as clock:
                    await team.place("hang")
                    await peer.started.get()
                    clock.advance(remaining)
                    assert await peer.deleted.get() == await peer.created.get()
                    assert (
                        await outcomes.get() == "worker turn_interrupted (TimeoutError)"
                    )

    async def test_committed_reply_in_transit_survives_guest_expiry(
        self, managed_broker: Path, tmp_path: Path, broker_relay: BrokerRelay
    ) -> None:
        async with compute(tmp_path / "compute") as (peer, backend):
            peer.after_reply.clear()
            team = Team(
                "team",
                placement=PeerPlacement(backend),
                env=PROVIDER_ENV,
                clock=EpochClock(time()),
            )
            team.add("worker", codex("sample"))
            async with team:
                budget = Budget(timeout=5)
                broker_relay.hold_delivery = agent_subject(OWNER).encode()
                broker_relay.release.clear()
                with loop_clock() as clock:
                    asking = asyncio.create_task(team.ask("result", budget=budget))
                    try:
                        await broker_relay.held.wait()
                        await peer.replied.wait()
                        clock.advance(budget.timeout)
                        await peer.deleted.get()
                    finally:
                        broker_relay.release.set()
                    assert await asking == "result"

    async def test_close_reports_unexpected_broker_exit(
        self, managed_broker: Path, tmp_path: Path, broker_relay: BrokerRelay
    ) -> None:
        async with compute(tmp_path / "compute") as (_, backend):
            team = Team(
                "team",
                home=tmp_path / "home-team",
                placement=PeerPlacement(backend),
                env=PROVIDER_ENV,
            )
            team.add("worker", codex("sample"))
            # Broker loss cancels the task that opened the mesh. Let it finish first.
            assert await asyncio.create_task(team.ask("ready")) == "ready"
            kill(broker_relay.broker.pid)
            await broker_relay.broker.wait_exited()
            with pytest.raises(ServerExited) as error:
                await team.close()
            assert error.value.returncode == -signal.SIGKILL

    async def test_interrupted_sender_cannot_fail_the_next_delegation(
        self, managed_broker: Path, tmp_path: Path
    ) -> None:
        async with compute(tmp_path / "compute") as (peer, backend):
            peer.after_reply.clear()
            team = Team(
                "team",
                placement=PeerPlacement(backend),
                env=PROVIDER_ENV,
                clock=EpochClock(time()),
            )
            reviewing = asyncio.Event()
            release = asyncio.Event()

            @team.entry
            @team.agent(peers=["worker", "reviewer"])
            async def lead(text: str) -> str:
                first = await ask("worker", text)
                return await ask("reviewer", first)

            @team.agent(peers=["lead"])
            async def reviewer(text: str) -> str:
                reviewing.set()
                await release.wait()
                return text + " reviewed"

            team.add("worker", codex("sample"), peers=["lead"])
            async with team:
                budget = Budget(timeout=5)
                with loop_clock() as clock:
                    asking = asyncio.create_task(team.ask("first", budget=budget))
                    await reviewing.wait()
                    clock.advance(budget.timeout)
                    await peer.deleted.get()
                    release.set()
                    assert await asking == "first reviewed"

    async def test_close_during_task_opening_rejects_the_ask_and_allows_restart(
        self, managed_broker: Path, tmp_path: Path
    ) -> None:
        async with compute(tmp_path / "compute") as (_, backend):
            team = Team("team", placement=PeerPlacement(backend), env=PROVIDER_ENV)
            team.add("worker", codex("sample"))
            async with team:
                result, closed = await asyncio.gather(
                    team.ask("first"), team.close(), return_exceptions=True
                )
                assert isinstance(result, AskError)
                assert closed is None
                assert await team.ask("again") == "again"

    async def test_concurrent_closers_observe_unconfirmed_stop(
        self, managed_broker: Path, tmp_path: Path
    ) -> None:
        async with compute(tmp_path / "compute") as (peer, backend):
            peer.finish.clear()
            peer.stop.clear()
            peer.stop_failed = True
            team = Team("team", placement=PeerPlacement(backend), env=PROVIDER_ENV)
            team.add("worker", codex("sample"))
            asking = asyncio.create_task(team.ask("hang"))
            await peer.started.get()
            closing = asyncio.create_task(team.close())
            try:
                await peer.stopping.wait()
                with pytest.raises(AskError, match="worker turn_interrupted"):
                    await asking
                with pytest.raises(AskError, match="closing"):
                    await team.ask("again")
                another = asyncio.create_task(team.close())
            finally:
                peer.stop.set()
            results = await asyncio.gather(closing, another, return_exceptions=True)
            for failure in results:
                assert isinstance(failure, ExceptionGroup)
                assert failure.subgroup(UnresolvedAllocation) is not None
            assert peer.deleted.empty()

    async def test_linux_or_intel_start_names_apple_silicon(self) -> None:
        if apple_silicon():
            pytest.skip("Apple silicon reports a missing asset instead")
        team = Team("factory", placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="Apple silicon"):
            await team.ask("reverse")

    async def test_cursor_member_fails_start_and_names_cursor(self) -> None:
        team = Team("factory", placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", cursor("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="Cursor"):
            await team.ask("reverse")

    async def test_missing_codex_key_fails_start_and_names_the_key(self) -> None:
        team = Team(
            "factory", placement=microvm(), env={"ANTHROPIC_API_KEY": "scripted"}
        )
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="CODEX_API_KEY"):
            await team.ask("reverse")

    async def test_missing_claude_key_fails_start_and_names_the_key(self) -> None:
        team = Team("factory", placement=microvm(), env={"CODEX_API_KEY": "scripted"})
        team.add("reviewer", claude("review"), peers=[])
        team.entry("reviewer")
        with pytest.raises(AskError, match="ANTHROPIC_API_KEY"):
            await team.ask("review")

    async def test_apple_silicon_missing_asset_names_the_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        if not apple_silicon():
            pytest.skip("missing-asset proof runs on Apple silicon")
        monkeypatch.chdir(tmp_path)
        team = Team("factory", placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="missing VM asset vfkit"):
            await team.ask("reverse")

    async def test_openai_api_key_on_linux_or_intel_does_not_fail_for_the_codex_key(
        self,
    ) -> None:
        if apple_silicon():
            pytest.skip("Apple silicon reports a missing asset instead")
        team = Team(
            "factory",
            placement=microvm(),
            env={"OPENAI_API_KEY": "scripted", "ANTHROPIC_API_KEY": "scripted"},
        )
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="Apple silicon"):
            await team.ask("reverse")

    async def test_openai_api_key_on_apple_silicon_does_not_fail_for_the_codex_key(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        if not apple_silicon():
            pytest.skip("missing-asset proof runs on Apple silicon")
        monkeypatch.chdir(tmp_path)
        team = Team(
            "factory",
            placement=microvm(),
            env={"OPENAI_API_KEY": "scripted", "ANTHROPIC_API_KEY": "scripted"},
        )
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="missing VM asset vfkit"):
            await team.ask("reverse")

    @pytest.mark.usefixtures("failing_docker")
    async def test_caller_supplied_home_can_start_again_after_close(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        if not apple_silicon():
            pytest.skip("home reuse reaches disk prep on Apple silicon")
        monkeypatch.chdir(tmp_path)
        plant_assets(tmp_path)
        home = tmp_path / "factory"
        team = Team("factory", home=home, placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        try:
            with pytest.raises(
                AskError, match="docker could not build the member disk"
            ):
                await team.ask("reverse")
        finally:
            await team.close()
        restarted = Team("factory", home=home, placement=microvm(), env=PROVIDER_ENV)
        restarted.add("developer", codex("reverse"), peers=[])
        restarted.entry("developer")
        try:
            with pytest.raises(
                AskError, match="docker could not build the member disk"
            ):
                await restarted.ask("reverse")
        finally:
            await restarted.close()
        assert home.is_dir()

    @pytest.mark.usefixtures("failing_docker")
    async def test_docker_disk_build_failure_is_an_ask_error(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        if not apple_silicon():
            pytest.skip("disk build runs on Apple silicon")
        monkeypatch.chdir(tmp_path)
        plant_assets(tmp_path)
        team = Team("factory", placement=microvm(), env=PROVIDER_ENV)
        team.add("developer", codex("reverse"), peers=[])
        team.entry("developer")
        with pytest.raises(AskError, match="docker could not build the member disk"):
            await team.ask("reverse")
