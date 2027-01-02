"""Build task decisions with the same envelope and digest as a live sender."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from secrets import token_urlsafe
from uuid import UUID, uuid7

from pydantic import TypeAdapter

from tachles.broker.directory import Credential
from tachles.broker.server import RunningServer
from tachles.bus.client import Connection, connect
from tachles.bus.history import TaskStream
from tachles.contract.envelope import MAX_ENVELOPE_BYTES, Envelope
from tachles.contract.protocol import Reason, Received, Send
from tachles.contract.spawn import SpawnContract
from tachles.sidecar.entries import Admit, Published, SendEntry, Start
from tachles.sidecar.history import Event, Opened, advance
from tachles.sidecar.reservation import reserve_publication, send_intent, send_subject
from tachles.sidecar.retained import Write
from tachles.sidecar.state import Opening, Task, operation_key
from tachles.telemetry.context import Parent
from tests.toolkit.conversations import SOURCE, incoming, opening

EVENT = TypeAdapter(Event)
HISTORY_BYTES = 64 * 1024


class CheckedHistory:
    """Compare every accepted decision with a fresh replay of the serialized prefix."""

    def __init__(self, request: Opening) -> None:
        self.request = request
        self._prior: Task | None = None
        self._records: list[str] = []

    def append(self, event: Event) -> Task:
        task = advance(self.request.operation_id, self._prior, event)
        raw = event.model_dump_json()
        assert self.request.payload not in raw
        self._records.append(raw)
        restored = None
        for record in self._records:
            restored = advance(task.id, restored, EVENT.validate_json(record))
        assert restored == task
        self._prior = task
        return task

    def admit_opening(self, worker: SpawnContract) -> tuple[Task, Received]:
        first, message = first_claim(self.request)
        self.append(first)
        fact = published(message)
        task = self.append(fact)
        item = incoming(message)
        claim = Admit.decide(task, item, task.sends[fact.key], worker.name, uuid7())
        task = self.append(claim)
        return task, task.received(item, worker, claim.delivery)


def published(message: Envelope, *, refused: bool = False) -> Published:
    return Published(
        key=operation_key(message.sender, message.operation_id),
        message=message.id,
        refused=refused,
    )


def send_entry(
    task: Task, request: Opening | Send, sender: SpawnContract
) -> tuple[SendEntry, Envelope]:
    subject = send_subject(request, sender, task)
    assert not isinstance(subject, Reason)
    proposal = reserve_publication(
        task,
        request,
        sender,
        subject,
        send_intent(request),
        MAX_ENVELOPE_BYTES,
        uuid7(),
    )
    assert not isinstance(proposal, Reason)
    reserved, step = proposal
    return SendEntry(operation=request.operation_id, step=step), reserved.envelope


def first_claim(
    request: Opening, launch: UUID | None = None
) -> tuple[Opened, Envelope]:
    start = Start(
        opening=Parent.unrecorded(),
        rules=request.conversation,
        budget=request.budget,
        delegates=request.delegates,
    )
    task = start.create(request.operation_id, request.trace_id, 1.0)
    send, message = send_entry(task, request, SOURCE)
    binding = (request.target, launch) if launch else None
    return Opened(
        trace_id=task.trace_id,
        created=task.created,
        send=send.model_copy(update={"start": start, "binding": binding}),
    ), message


async def append_broken_opening(stream: TaskStream) -> UUID:
    """Store a first claim that incorrectly names an earlier task revision."""
    first, message = first_claim(opening())
    broken = Write(task_id=message.task_id, previous=1, write_id=uuid7(), event=first)
    await stream.append(message.task_id, 0, broken.model_dump_json().encode())
    return message.task_id


def credential(user: str) -> Credential:
    return Credential(user, token_urlsafe(32), f"_INBOX.{user}", 0)


@asynccontextmanager
async def signed_in(
    server: RunningServer, user: Credential
) -> AsyncIterator[Connection]:
    async with connect(
        server.url,
        user=user.user,
        password=user.password,
        inbox_prefix=user.inbox_prefix,
        reconnect=False,
    ) as connection:
        yield connection
