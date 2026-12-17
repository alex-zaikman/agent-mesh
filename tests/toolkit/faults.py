"""Forward real relay packets between two TLS hubs, withholding one consent stage."""

from __future__ import annotations

import asyncio
import fcntl
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from enum import StrEnum
from pathlib import Path

from agentmesh.bus.client import Connection, Subscription, connect
from agentmesh.contract.remote import Challenge, ConsentRequest, Outcome, Result, packet
from agentmesh.contract.subjects import relay_subject
from agentmesh.database.evidence import Ledger, Record
from agentmesh.spawner import HarnessSpec, RemoteLink, serve_worker
from agentmesh.spawner.harness import prepare
from agentmesh.spawner.remote import binding
from agentmesh.spawner.transport import PROBES_PER_LEASE
from agentmesh.steering.chat import Approval, Decision, Update
from tests.toolkit.chat import Workforce
from tests.toolkit.filepeer import COMPLETION_LOCK, INTERRUPT_BEFORE_COMPLETION
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.hub import PEER, ROUTE, hub


class Loss(StrEnum):
    REPLY = "reply"
    CONFIRMATION = "confirmation"
    RECEIPT = "receipt"
    EFFECT = "effect"


class Relay:
    def __init__(self, loss: Loss) -> None:
        self.loss = loss
        self.confirm: int | None = None
        self.receipt: int | None = None
        self.received = asyncio.Event()
        self.dropped = asyncio.Event()

    async def forward(self, source: Subscription, target: Connection) -> None:
        while True:
            message = await source.next(None)
            frame = packet(message.payload)
            body = frame.body
            if self.loss == Loss.REPLY and isinstance(body, Result) and body.sent:
                self.dropped.set()
                continue
            if isinstance(body, Outcome) and body.effect is None:
                self.receipt = frame.index
            if (
                not frame.worker
                and isinstance(body, Result)
                and frame.index == self.receipt
                and body.ok
            ):
                self.received.set()
            if isinstance(body, ConsentRequest) and body.confirm:
                self.confirm = frame.index
            if (
                self.loss == Loss.CONFIRMATION
                and not frame.worker
                and isinstance(body, Result)
                and frame.index == self.confirm
            ) or (
                isinstance(body, Outcome)
                and (
                    self.loss == Loss.RECEIPT
                    or self.loss == Loss.EFFECT
                    and body.effect
                )
            ):
                # A crash must wait for durable effect evidence even if the receipt was lost.
                if isinstance(body, Outcome) and body.effect is None:
                    continue
                self.dropped.set()
                continue
            await target.publish(message.subject, message.payload)


@asynccontextmanager
async def endpoint(link: RemoteLink) -> AsyncIterator[tuple[Subscription, Connection]]:
    async with (
        link.endpoint() as (url, password, tls),
        connect(url, user=link.host, password=password, tls=tls) as connection,
    ):
        source = await connection.subscribe(relay_subject(link.peer, link.host))
        await connection.flush()
        yield source, connection


async def wait_for_late_join(source: Subscription) -> None:
    """Leave only the last probe of the initial lease for the owner."""
    for _ in range(PROBES_PER_LEASE - 1):
        frame = packet((await source.next(None)).payload)
        assert frame.worker and frame.peer is None and isinstance(frame.body, Challenge)


@asynccontextmanager
async def split(
    root: Path, relay: Relay
) -> AsyncIterator[tuple[RemoteLink, RemoteLink]]:
    left, right = root / "left", root / "right"
    left.mkdir()
    right.mkdir()
    async with (
        hub(left) as (owner, ingress),
        hub(right) as (egress, worker),
        endpoint(ingress) as (requests, to_owner),
        endpoint(egress) as (responses, to_worker),
        asyncio.TaskGroup() as group,
    ):
        outgoing = group.create_task(relay.forward(requests, to_worker))
        incoming = group.create_task(relay.forward(responses, to_owner))
        try:
            yield owner, worker
        finally:
            outgoing.cancel()
            incoming.cancel()


async def file_card(team: Workforce, thread: str, approve: bool) -> Decision:
    original, message, post = await team.chat.posts.get()
    assert original == thread and isinstance(message, Approval), message
    assert message.text.startswith(
        "Codex file change from peer\nAction: Create file with exact JSON string content\n"
        'Target: sample.txt\nReason: "hello\\n"\nExpires '
    ), message
    return Decision("owner", thread, post.id, message.token, approve)


async def approve_file(team: Workforce, thread: str, relay: Relay) -> Decision:
    choice = await file_card(team, thread, True)
    workspace = team.configs.config(PEER.name).workspace
    # Completion can overtake the receipt. Only order them for effect-only loss.
    if (
        relay.loss == Loss.EFFECT
        and not (workspace / INTERRUPT_BEFORE_COMPLETION).exists()
    ):
        with (workspace / COMPLETION_LOCK).open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            team.chat.incoming.put_nowait(choice)
            await relay.received.wait()
    else:
        team.chat.incoming.put_nowait(choice)
    await team.post(thread, Update("Approval recorded. Awaiting the caller's outcome."))
    return choice


async def entry(owner: RemoteLink, choice: Decision) -> Record:
    assert owner.state_dir
    ledger = Ledger(
        owner.state_dir, owner.host, owner.peer, binding(choice.actor, ROUTE)
    )
    (row,) = [row async for row in ledger.entries() if row.address.card == choice.card]
    assert (row.address.thread, row.address.owner, row.native) == (
        choice.thread,
        choice.actor,
        True,
    )
    return row


def file_spec(configs: Harnesses) -> HarnessSpec:
    binary = configs.root / "filepeer"
    binary.write_text(
        f"#!{sys.executable} -I\n" + Path(__file__).with_name("filepeer.py").read_text()
    )
    binary.chmod(0o700)
    config = replace(
        configs.config(PEER.name), executable=binary, native_approvals=True
    )
    return prepare(ROUTE, "codex", config, None, None, None)


async def interrupt(
    team: Workforce, owner: RemoteLink, worker: RemoteLink, relay: Relay
) -> Record:
    spec = file_spec(team.configs)
    async with (
        asyncio.TaskGroup() as services,
        team.configured(team.chat, "owner", local=False) as host,
    ):
        services.create_task(serve_worker(worker, "owner", ROUTE, spec))
        proxy = await host.team.attach_remote(owner, "owner", PEER, ROUTE)
        async with asyncio.TaskGroup() as jobs:
            jobs.create_task(host.run())
            try:
                thread, opening = await team.start()
                await team.manager.client.delegate("peer", "file", parent=opening)
                choice = await approve_file(team, thread, relay)
                await relay.dropped.wait()
                row = await entry(owner, choice)
                await host.team.wait_remote(
                    proxy, row.outcome.evidence.assignment.message
                )
                return row
            finally:
                team.chat.incoming.put_nowait(None)


async def restart(team: Workforce, owner: RemoteLink, worker: RemoteLink) -> None:
    peer = team.staff["peer"]
    async with (
        asyncio.TaskGroup() as services,
        team.configured(team.chat, "owner", local=False) as host,
    ):
        services.create_task(serve_worker(worker, "owner", ROUTE, peer.start))
        await host.team.attach_remote(owner, "owner", PEER, ROUTE)
        await host.team.reconcile_remote()
        assert peer.messages.empty()
