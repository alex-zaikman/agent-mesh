"""Build task decisions with the same envelope and digest as a live sender."""

from __future__ import annotations

from uuid import UUID, uuid7

from tachles.contract.envelope import MAX_ENVELOPE_BYTES, Envelope
from tachles.contract.protocol import Reason, Send
from tachles.contract.spawn import SpawnContract
from tachles.sidecar.entries import SendEntry, Start
from tachles.sidecar.history import Opened
from tachles.sidecar.reservation import reserve_publication, send_intent, send_subject
from tachles.sidecar.state import Opening, Task
from tachles.telemetry.context import Parent
from tests.toolkit.conversations import SOURCE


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
