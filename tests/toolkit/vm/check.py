"""Observe vfkit and its separate Virtualization.framework process across crashes."""

import asyncio
import os
import select
import signal
import socket
import subprocess
import sys
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, closing
from pathlib import Path
from uuid import uuid4

import pytest

from tachles.contract.relay import SOCKET_ENV
from tachles.proc.tasks import run_blocking
from tachles.runtimes.microvm import MicroVMRuntime
from tachles.runtimes.sandbox import Allocations, SandboxError, UnresolvedAllocation
from tachles.runtimes.vfkit import Job
from tachles.sidecar.sandbox import cleanup, recover
from tachles.spawner.microvm import MicroVM
from tests.toolkit.guest import admitted_work
from tests.toolkit.vm.assets import ASSETS
from tests.toolkit.vm.streams import pair

WAIT = f"""
import os, socket, sys
with socket.socket(socket.AF_UNIX) as client:
    client.connect(os.environ[{SOCKET_ENV!r}])
    client.sendall(sys.stdin.buffer.read() + b'\\n')
    assert client.recv(3)==b'ok\\n'
"""


class SampleVM(MicroVM):
    """Expose the live allocation store before any mesh shutdown or recovery."""

    store: Allocations

    @asynccontextmanager
    async def open(self, agent: str) -> AsyncGenerator[MicroVMRuntime]:
        async with super().open(agent) as runtime:
            self.store = runtime.store
            yield runtime


def factory(
    state: Path,
    name: str,
    *,
    sample: tuple[str, str] | None = None,
    keys: dict[str, str] | None = None,
) -> SampleVM:
    """Run the sample with its step ("ask" or "refused") and that step's target."""
    return SampleVM(
        state=state / name,
        keys=keys,
        workspace=ASSETS / f"{name}.img",
        vfkit=ASSETS / "vfkit",
        kernel=ASSETS / "kernel",
        initrd=ASSETS / "initrd",
        argv=("/app/python/bin/python3", "/app/sample.py", name, *sample)
        if sample
        else ("/app/python/bin/python3", "-c", WAIT),
    )


def watch(job, events):
    detail = subprocess.check_output(["launchctl", "print", job.target], text=True)
    [owner] = [
        int(line.split()[-1])
        for line in detail.splitlines()
        if line.strip().startswith("pid = ")
    ]
    child = int(subprocess.check_output(["pgrep", "-P", str(owner), "-x", "vfkit"]))
    assert os.getpgid(child) == owner
    rows = subprocess.check_output(["lsof", "-n", str(job.disk)], text=True)
    [vm] = [
        int(row.split()[1])
        for row in rows.splitlines()[1:]
        if row.split()[3].endswith("r")
    ]
    events.control(
        [
            select.kevent(
                pid,
                filter=select.KQ_FILTER_PROC,
                flags=select.KQ_EV_ADD,
                fflags=select.KQ_NOTE_EXIT,
            )
            for pid in (owner, child, vm)
        ],
        0,
    )
    return child


async def stopped(events):
    start = time.monotonic()
    for _ in range(3):
        assert await run_blocking(events.control, [], 1, 15), "orphaned compute"
    print("owner and compute exited", round(time.monotonic() - start, 3), flush=True)


async def failed_boot(state: Path) -> None:
    async with factory(state, "a").open("a") as runtime:
        vm = runtime.new(uuid4())
        try:
            await vm.allocate()
            # Stop the child via its real owner before the guest can connect.
            assert vm.control is not None
            vm.control.shutdown(socket.SHUT_WR)
            with pytest.raises(SandboxError, match="stopped before guest connection"):
                await vm.prepare_bridge(asyncio.get_running_loop().time() + 30)
            assert not vm.can_start()
        finally:
            await cleanup(vm, 10)
        assert not await runtime.store.pending()
        print("early exit rejected before admission", flush=True)


@asynccontextmanager
async def running(state, name):
    async with (
        factory(state, name).open(name) as runtime,
        pair() as (host, (source, sink)),
    ):
        vm = runtime.new(uuid4())
        before = time.monotonic()
        try:
            await vm.allocate()
            await vm.prepare_bridge(asyncio.get_running_loop().time() + 30)
            vm.start(await admitted_work(name))
            exchange = asyncio.create_task(vm.exchange(*host))
            try:
                assert await source.readline() == name.encode() + b"\n"
                print("active", name, round(time.monotonic() - before, 3), flush=True)
                yield vm, exchange, sink
            finally:
                exchange.cancel()
                await asyncio.gather(exchange, return_exceptions=True)
        finally:
            if not vm.allocation.unresolved and not vm.allocation.result:
                await cleanup(vm, 10)


async def worker(state):
    async with running(state, "a") as (vm, _, _):
        print(vm.job.attempt, flush=True)
        await asyncio.Event().wait()


async def crash_worker(state):
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "tests.toolkit.vm.check",
        str(state),
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        assert (await process.stdout.readline()).startswith(b"active")
        job = Job(state / "a", (await process.stdout.readline()).decode().strip())
        with closing(select.kqueue()) as events:
            await run_blocking(watch, job, events)
            process.kill()
            await process.wait()
            await stopped(events)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
        backend = factory(state, "a")
        await backend.reconcile("a")
    await backend.reconcile("a")
    assert not job.directory.exists()
    print("worker death recovered", flush=True)


async def crash_owner(state):
    async with running(state, "b") as (peer, reply, output):
        async with running(state, "a") as (vm, exchange, _):
            job = vm.job
            with closing(select.kqueue()) as events:
                child = await run_blocking(watch, job, events)
                os.kill(child, signal.SIGSTOP)
                await run_blocking(
                    subprocess.run,
                    ["launchctl", "kill", "SIGKILL", job.target],
                    check=True,
                )
                await stopped(events)
            with pytest.raises((ExceptionGroup, ConnectionError)):
                await exchange
            with pytest.raises(UnresolvedAllocation):
                await cleanup(vm, 0.5)
            assert not vm.allocation.released and not job.receipt.exists()
        async with factory(state, "a").open("a") as runtime:
            with pytest.raises(UnresolvedAllocation):
                await recover(runtime, 0.5)
        output.write(b"ok\n")
        await reply
        await cleanup(peer, 10)
        # Only the external observer has verified both exit events. Never
        # fabricate a receipt or mark this allocation released.
        await run_blocking(job.unload)
        await run_blocking(job.remove)
        print("supervisor death quarantined, peer survived", flush=True)


if __name__ == "__main__":
    asyncio.run(worker(Path(sys.argv[1])))
