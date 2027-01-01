"""Prove teardown independently of local callers, with a parent observing real exits."""

from __future__ import annotations

import asyncio
import faulthandler
import os
import select
import shutil
import signal
import subprocess
import sys
import time
from contextlib import closing, suppress
from pathlib import Path

import pytest

from tachles import AskError, Team, codex
from tachles.broker.installer import managed_path
from tachles.contract import presets
from tachles.contract.conversation import Budget, Kind
from tachles.proc.tasks import run_blocking
from tachles.runtimes.vfkit import SERVICE_NOT_FOUND, Job
from tachles.settings.sidecar import SidecarSettings
from tachles.spawner import NoticeKind, SpawnContract, open_mesh
from tachles.spawner.placement import MicroVMPlacement
from tests.toolkit.binary import NATS_SERVER
from tests.toolkit.clock import EpochClock
from tests.toolkit.meshes import Participant, assert_delivery_notice, require_receipt
from tests.toolkit.servers import pinned
from tests.toolkit.vm.assets import ASSETS
from tests.toolkit.vm.check import SampleVM, factory, watch

# Includes boot. A missing readiness message is a failure, never an expiry pass.
BUDGET = Budget(timeout=20)
LIMIT = SidecarSettings().shutdown_timeout


async def independent(state: Path) -> None:
    async with open_mesh(
        pinned(), default_conversation=presets.request_reply()
    ) as mesh:
        source = Participant()
        await source.spawn(mesh, "source", durable=False, can_talk_to=["a", "b"])
        ready = Participant()
        await ready.spawn(mesh, "ready", durable=False, can_talk_to=["a"])
        notices = asyncio.Queue()
        guest = factory(state, "a", sample=("hang", "ready"))
        worker = await mesh.spawn(
            SpawnContract("a", ["source", "ready"]),
            guest,
            on_notice=notices.put_nowait,
        )
        await mesh.spawn(
            SpawnContract("b", ["source"]), factory(state, "b", sample=("refused", "a"))
        )
        grants = {"a": presets.request_reply()}
        opened = time.monotonic()
        sent = require_receipt(
            await source.send("a", "hang", budget=BUDGET, delegates=grants)
        )
        assert await ready.next() == "hang"
        require_receipt(
            await ready.reply(await ready.messages.get(), Kind.RESULT, "hang")
        )
        print("ready", opened, flush=True)
        assert_delivery_notice(await notices.get(), NoticeKind.TURN_INTERRUPTED, sent)
        while worker.active_turn_id:
            await asyncio.sleep(0.01)
        assert not await guest.store.pending()
        print("released", flush=True)
        await asyncio.to_thread(input)
        for target in ("b", "a"):
            receipt = require_receipt(
                await source.send(
                    target, "fresh", delegates=grants if target == "a" else None
                )
            )
            if target == "a":
                assert await ready.next() == "fresh"
                await ready.reply(await ready.messages.get(), Kind.RESULT, "fresh")
            assert await source.next() == "fresh"
            assert (await source.messages.get()).in_reply_to == receipt.message_id
        print("peer and fresh turn replied", flush=True)


class SamplePlacement(MicroVMPlacement):
    """Use the qualification image instead of a hosted harness."""

    def __init__(self, pair: bool):
        self.pair = pair
        self.guests: dict[str, SampleVM] = {}

    def validate(self):
        for asset in ("vfkit", "kernel", "initrd", "a.img", "b.img"):
            assert (ASSETS / asset).is_file()

    async def prepare(self, member, harness, store, role, skills, keys):
        step = ("ask", "b") if self.pair and member == "a" else ("hang", "ready")
        guest = factory(store, member, sample=step, keys=keys)
        self.guests[member] = guest
        return guest


async def local(state: Path, case: str) -> None:
    destination = managed_path()
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(NATS_SERVER, destination)
    pair = case != "waiter"
    placement = SamplePlacement(pair)
    team = Team(
        "local",
        home=state,
        placement=placement,
        env={"CODEX_API_KEY": "scripted"},
        clock=EpochClock(time.time()),
    )
    team.add("a", codex("sample"), peers=["b" if pair else "ready"])
    if pair:
        team.add("b", codex("sample"), peers=["a", "ready"])
    team.entry("a")
    entered = asyncio.Event()

    @team.agent(peers=["b" if pair else "a"])
    async def ready(text: str) -> str:
        print("ready", opened, flush=True)
        entered.set()
        return text

    opened = time.monotonic()
    try:
        if case == "interrupt":
            await team.ask("hang")
            raise AssertionError("unexpected reply")
        asking = asyncio.create_task(team.ask("hang", budget=None if pair else BUDGET))
        if pair:
            await entered.wait()
            await asyncio.to_thread(input)
            await team.close()
        with pytest.raises(AskError, match="a turn_interrupted"):
            await asking
        if not pair:
            while await placement.guests["a"].store.pending():
                await asyncio.sleep(0.01)
        print("released", flush=True)
        if not pair:
            await asyncio.to_thread(input)
    finally:
        await team.close()


async def run_case(state: Path, case: str) -> None:
    state.mkdir()
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        __spec__.name,
        str(state),
        case,
        env={**os.environ, "HOME": str(state)},
        start_new_session=True,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    assert process.stdout and process.stdin
    closing_team = case in ("close", "interrupt")
    members = "ab" if closing_team else "a"
    jobs = []
    try:
        with closing(select.kqueue()) as events:
            async with asyncio.timeout(SidecarSettings().startup_timeout):
                line = await process.stdout.readline()
                assert line.startswith(b"ready "), (case, line)
                opened = float(line.split()[1])
                for name in members:
                    [plist] = (state / name).glob("*/owner.plist")
                    job = Job(state / name, plist.parent.name)
                    jobs.append(job)
                    await run_blocking(watch, job, events)
            start = time.monotonic()
            if case == "interrupt":
                os.killpg(process.pid, signal.SIGINT)
            if case == "close":
                process.stdin.write(b"go\n")
            trigger = start if closing_team else opened + BUDGET.timeout
            deadline = trigger + LIMIT
            async with asyncio.timeout(deadline - start):
                for _ in range(3 * len(jobs)):
                    assert await run_blocking(
                        events.control, [], 1, max(0, deadline - time.monotonic())
                    )
                    assert time.monotonic() >= trigger, f"{case} exited before trigger"
                for job in jobs:
                    while job.directory.exists() or job.receipt.exists():
                        await asyncio.sleep(0.01)
                    assert not job.sockets.exists()
                    assert (
                        await run_blocking(
                            subprocess.run,
                            ["launchctl", "print", job.target],
                            capture_output=True,
                            check=False,
                        )
                    ).returncode == SERVICE_NOT_FOUND
                if not closing_team:
                    assert await process.stdout.readline() == b"released\n"
                    process.stdin.write(b"verified\n")
            print(
                case,
                "verified exits and removal",
                [job.attempt for job in jobs],
                round(time.monotonic() - trigger, 3),
                flush=True,
            )
            async with asyncio.timeout(
                deadline - time.monotonic() + pinned().stop_timeout
                if closing_team
                else SidecarSettings().startup_timeout
            ):
                output = await process.stdout.read()
                status = await process.wait()
            if case == "interrupt":
                assert status == 130, status
            else:
                assert status == 0, (status, output)
                if case == "close":
                    assert output == b"released\n"
            with pytest.raises(ProcessLookupError):
                os.killpg(process.pid, 0)
            for name in members:
                async with factory(state, name).open(name) as runtime:
                    assert not await runtime.store.pending()
            print(case, "runner", status, output.decode().strip(), flush=True)
    except BaseException:
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        await process.wait()
        for name in members:
            await factory(state, name).reconcile(name)
        raise


if __name__ == "__main__":
    root = Path(sys.argv[1])
    mode = sys.argv[2]
    faulthandler.dump_traceback_later(SidecarSettings().startup_timeout + LIMIT)
    try:
        asyncio.run(independent(root) if mode == "guard" else local(root, mode))
    except KeyboardInterrupt:
        sys.exit(130)
