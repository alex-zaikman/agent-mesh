"""Independent direct relay endpoints for abrupt process loss."""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from agentmesh.database.evidence import Record
from agentmesh.proc.child import spawn, stop
from agentmesh.spawner import RemoteLink, serve_worker
from agentmesh.spawner.manager import REMOTE_UNCONFIRMED
from agentmesh.spawner.remote import binding
from agentmesh.spawner.transport import Session
from agentmesh.steering.chat import Update
from tests.toolkit.chat import Participant, Workforce
from tests.toolkit.faults import Loss, Relay, entry, file_card, file_spec
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.hub import PEER, ROUTE, WorkerGate, assignment
from tests.toolkit.processes import HUNG_TEST_GUARD, is_running


def unknown_effect(row: Record, *, received: bool) -> Update:
    receipt = "confirmed" if received else "unknown"
    return Update(
        f"{row.outcome.evidence.operation} · Decision approved. Worker receipt {receipt}. File effect unknown."
    )


def assert_unknown_effect(team: Workforce, row: Record) -> None:
    # EOF can cancel the initial receipt before it reaches the owner.
    if not row.outcome.received:
        thread, update, _ = team.chat.posts.get_nowait()
        assert (thread, update) == (
            row.address.thread,
            unknown_effect(row, received=True),
        )
    assert team.chat.posts.empty()


@asynccontextmanager
async def endpoint(
    link: RemoteLink,
    role: Literal["owner", "worker", "file"],
    *,
    root: Path | None = None,
) -> AsyncGenerator[asyncio.subprocess.Process]:
    # Own the dead worker's socket directory from the surviving process.
    with TemporaryDirectory() as directory:
        process = await spawn(
            [
                sys.executable,
                "-m",
                "tests.toolkit.remote_process",
                role,
                link.host,
                link.peer,
                link.hub,
                str(link.ca),
                str(link.password_file),
                str(link.state_dir),
                *([str(root)] if root else []),
            ],
            env={**os.environ, "TMPDIR": directory},
            stdout=asyncio.subprocess.PIPE,
        )
        try:
            yield process
        finally:
            await stop(process, 0, lambda: None)


async def crash_file_worker(
    team: Workforce, owner: RemoteLink, worker: RemoteLink, relay: Relay
) -> Record:
    workspace = team.configs.config(PEER.name).workspace
    async with (
        team.configured(team.chat, "owner", local=False) as host,
        endpoint(worker, "file", root=team.configs.root) as process,
    ):
        await host.team.attach_remote(owner, "owner", PEER, ROUTE)
        async with asyncio.TaskGroup() as jobs:
            jobs.create_task(host.run())
            thread, opening = await team.start()
            await team.manager.client.delegate(PEER.name, "file", parent=opening)
            choice = await file_card(team, thread, True)
            team.chat.incoming.put_nowait(choice)
            await team.post(
                thread, Update("Approval recorded. Awaiting the caller's outcome.")
            )
            await relay.dropped.wait()
            process.kill()
            assert await process.wait() == -signal.SIGKILL
            row = await entry(owner, choice)
            if relay.loss == Loss.RECEIPT:
                assert not row.outcome.received
            await team.post(thread, unknown_effect(row, received=row.outcome.received))
            await team.post(thread, Update(REMOTE_UNCONFIRMED))
            team.chat.incoming.put_nowait(None)
        assert not is_running(int((workspace / "filepeer.pid").read_text()))
        return row


async def main() -> None:
    role, host, peer, hub, ca, password, state, *args = sys.argv[1:]
    link = RemoteLink(
        host=host,
        peer=peer,
        hub=hub,
        ca=Path(ca),
        password_file=Path(password),
        state_dir=Path(state),
    )
    if role == "owner":
        # Only the owner transport runs here. No orphaned broker after SIGKILL.
        owner = Session(link, binding("owner", ROUTE), WorkerGate().owner)
        async with owner.open():
            await owner.call(assignment("in progress"), HUNG_TEST_GUARD)
    elif role == "file":
        (root,) = args
        await serve_worker(link, "owner", ROUTE, file_spec(Harnesses(Path(root))))
    else:
        worker = Participant()
        worker.release.clear()
        async with asyncio.TaskGroup() as group:
            group.create_task(serve_worker(link, "owner", ROUTE, worker.start))
            print((await worker.messages.get()).message_id, flush=True)


if __name__ == "__main__":
    asyncio.run(main())
