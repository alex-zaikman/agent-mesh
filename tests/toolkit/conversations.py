"""Explore every bounded path through a conversation."""

from __future__ import annotations

import asyncio
import sqlite3
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, closing, contextmanager, nullcontext
from pathlib import Path
from time import time
from typing import Literal
from uuid import UUID, uuid7

import pytest

from tachles.contract.conversation import Budget, Conversation, Kind, Role, Status
from tachles.contract.envelope import Envelope, encode_envelope
from tachles.contract.protocol import (
    Delegation,
    Reason,
    Received,
    Refused,
    Send,
    SendReceipt,
)
from tachles.contract.spawn import SpawnContract
from tachles.sidecar.state import (
    Duplicate,
    Incoming,
    Opening,
    Reserved,
    envelope_digest,
)
from tachles.sidecar.tasks import Tasks, open_tasks
from tachles.spawner import presets
from tachles.telemetry import context as ot

SOURCE = SpawnContract("source", can_talk_to=["worker"])
WORKER = SpawnContract("worker", can_talk_to=["source"])


def assert_refused(outcome: SendReceipt | Refused, reason: Reason) -> None:
    assert isinstance(outcome, Refused), outcome
    assert outcome.code == reason


@contextmanager
def refuse_journal_updates(
    store: Path, *, phase: Literal["finished", "retired"] | None = None
) -> Iterator[None]:
    """Keep reads available while real SQLite transactions fail."""
    (database,) = store.rglob("*.sqlite")
    with closing(sqlite3.connect(database)) as connection:
        target = "UPDATE ON tasks"
        if phase:
            target = f"INSERT ON task_entries WHEN NEW.kind='{phase}'"
        connection.execute(
            f"CREATE TRIGGER offline BEFORE {target} BEGIN SELECT RAISE(FAIL,'offline'); END"
        )
        try:
            yield
        finally:
            connection.execute("DROP TRIGGER offline")


type PublicationAttempt = Callable[[Tasks, Opening, Envelope], Awaitable[None]]


async def confirm_publication(owner: Tasks, root: Opening, message: Envelope) -> None:
    await owner.confirm(message, root, SOURCE, False)


async def observe_publication(owner: Tasks, root: Opening, message: Envelope) -> None:
    await owner.admit(incoming(message), WORKER, lambda: True, wake=True)


def disconnect_on_withdrawal() -> bool:
    """Cancel the writer at the next suspension, while withdrawing the handoff."""
    writer = asyncio.current_task()
    assert writer
    writer.cancel()
    return False


def retiring_sender() -> Callable[[], bool]:
    """Stop the sender at the first suspension during reservation."""
    active = asyncio.Event()
    active.set()
    asyncio.get_running_loop().call_soon(active.clear)
    return active.is_set


def paths(rules: Conversation) -> set[tuple[str, ...]]:
    completed = set()
    pending = [(rules.start,)]
    while pending:
        path = pending.pop()
        for role in Role:
            decision = rules.evaluate(path[-1], Counter(path), role)
            assert decision.status != Status.EXHAUSTED, path
            if decision.status == Status.CLOSED:
                completed.add(path)
            assert len(path) <= 9, path
            pending.extend((*path, kind) for kind in decision.kinds)
    return completed


def opening(budget: Budget | None = None) -> Opening:
    return Opening(
        requester=SOURCE.name,
        target=WORKER.name,
        payload="confidential",
        conversation=presets.collaboration(),
        budget=budget or Budget(),
        delegates={},
        operation_id=uuid7(),
    )


def incoming(message: Envelope, attempt: int = 1) -> Incoming:
    return Incoming(
        envelope=message,
        digest=envelope_digest(encode_envelope(message)),
        consumer="private",
        sequence=1,
        attempt=attempt,
    )


def core_incoming(message: Envelope) -> Incoming:
    return Incoming(
        envelope=message,
        digest=envelope_digest(encode_envelope(message)),
    )


async def reserve(owner: Tasks, request: Opening | Send) -> Envelope:
    sender = SOURCE if isinstance(request, Opening) else WORKER
    result = await owner.reserve(request, sender, lambda: True)
    assert isinstance(result, Reserved)
    return result.envelope


async def admit_traced_opening(owner: Tasks) -> tuple[UUID, Opening, Received]:
    """Admit after the sender's trace scope has ended."""
    with ot.trace_scope() as identity:
        task = opening()
        item = incoming(await reserve(owner, task))
    parent = await owner.admit(item, WORKER, lambda: True, wake=True)
    assert isinstance(parent, Received)
    return identity, task, parent


def reply(
    parent: Received, kind: str | Delegation, operation: UUID | None = None
) -> Send:
    return Send(
        id=1,
        payload="reply",
        operation_id=operation or uuid7(),
        conversation_id=parent.conversation_id,
        in_reply_to=parent.id,
        action=kind,
    )


type LaterSave = Callable[
    [Tasks, Envelope, Received], Awaitable[Reason | Duplicate | None]
]


async def refuse_revision(owner: Tasks, _: Envelope, parent: Received) -> Reason:
    denied = await owner.reserve(reply(parent, Kind.REVISION), WORKER, lambda: True)
    assert isinstance(denied.receipt, Refused)
    return denied.receipt.code


async def repeat_admission(owner: Tasks, message: Envelope, _: Received) -> Duplicate:
    result = await owner.admit(incoming(message), WORKER, lambda: True, wake=False)
    assert isinstance(result, Duplicate)
    return result


async def seal_task(owner: Tasks, message: Envelope, _: Received) -> None:
    await owner.seal(message.task_id)


async def assert_expired_delivery(
    owner: Tasks, item: Incoming, worker: SpawnContract, *, elapsed: float, limit: float
) -> None:
    notices = []
    decision = await owner.admit(
        item, worker, lambda: True, wake=True, report=notices.append
    )
    assert decision == Reason.EXPIRED
    (notice,) = notices
    assert (notice.task_id, notice.reason, notice.used, notice.limit) == (
        item.envelope.task_id,
        Reason.EXPIRED,
        elapsed,
        limit,
    )


async def assert_replayed(
    store: Path, owner: Tasks, *, clock: Callable[[], float] = time
) -> None:
    async with open_tasks(store, clock=clock) as reader:
        assert reader._tasks == owner._tasks


@asynccontextmanager
async def checked_owner(store: Path) -> AsyncIterator[Tasks]:
    async with open_tasks(store) as owner:
        yield owner
    await assert_replayed(store, owner)


@asynccontextmanager
async def checked_prefix(store: Path, live: Tasks | None) -> AsyncIterator[Tasks]:
    async with nullcontext(live) if live else checked_owner(store) as owner:
        yield owner
        await assert_replayed(store, owner)


async def play(store: Path, commands: list[str], live: Tasks | None = None) -> None:
    """Compare an update/result conversation with an independent bounded counter."""
    request = opening()
    async with checked_prefix(store, live) as owner:
        item = incoming(await reserve(owner, request))
        parent = await owner.admit(item, WORKER, lambda: True, wake=True)
    updates = 0
    done = False
    last = None
    for action in commands:
        async with checked_prefix(store, live) as owner:
            if action == "withdraw":
                item.attempt += 1
                with pytest.raises(InterruptedError):
                    await owner.admit(item, WORKER, lambda: False, wake=True)

                continue
            if action == "redeliver":
                item.attempt += 1
                retry = await owner.admit(item, WORKER, lambda: True, wake=True)
                assert (retry.id, retry.conversation_id, retry.delivery_attempt) == (
                    parent.id,
                    parent.conversation_id,
                    item.attempt,
                )
                assert [a.kind for a in retry.actions] == (
                    []
                    if done
                    else ["question", *(["update"] if updates < 3 else []), "result"]
                )
                continue
            if action == "replay" and last:
                previous, receipt = last
                assert await owner.reserve(previous, WORKER, lambda: True) == receipt
                continue
            command = reply(parent, action)
            outcome = await owner.reserve(command, WORKER, lambda: True)
            if (
                done
                or action not in ("result", "update")
                or (updates == 3 and action == "update")
            ):
                assert outcome.receipt.code == (Reason.CLOSED if done else Reason.KIND)
                continue
            done = action == "result"
            updates += int(not done)
            assert outcome.envelope.hops == updates + int(done)
            receipt = await owner.confirm(outcome.envelope, command, WORKER, False)
            last = (command, receipt)
