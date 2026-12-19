"""A queued request survives complete replacement of the broker and host."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid7

from agentmesh.bridge import Status
from agentmesh.contract.protocol import SendReceipt
from agentmesh.logs.events import ExportEvent
from agentmesh.telemetry import names
from tests.toolkit import offline
from tests.toolkit.exported import assert_child, message_span, total
from tests.toolkit.otlp import host_process, log_records, receiver


def test_offline_request_resumes_in_a_new_process(tmp_path: Path) -> None:
    payload = f"private-{uuid7()}"
    with receiver() as first:
        sent = host_process(
            offline.__name__, "publish", first.url, str(tmp_path), payload
        )
    receipt = SendReceipt.model_validate_json(sent.stdout)
    published = message_span(first.decode(), "send agent.worker", receipt.message_id)

    with receiver() as second:
        resumed = host_process(offline.__name__, "resume", second.url, str(tmp_path))
    completed = offline.Completed.model_validate_json(resumed.stdout)
    assert completed.text == payload.upper()
    assert (
        completed.request.message_id
        == completed.delivery.in_reply_to
        == receipt.message_id
    )
    assert completed.delivery.task_id == completed.request.task_id == receipt.task_id
    assert completed.delivery.status == Status.CLOSED
    assert completed.delivery.message_id == completed.reply.message_id
    assert completed.reply.trace_id == receipt.trace_id
    assert published.trace_id == receipt.trace_id.bytes

    batches = second.decode()
    received = message_span(batches, "process agent.worker", receipt.message_id)
    reply = message_span(batches, "send agent.owner", completed.reply.message_id)
    delivered = message_span(batches, "process agent.owner", completed.reply.message_id)
    assert_child(received, published)
    assert_child(reply, received)
    assert_child(delivered, reply)
    assert total(batches, names.SENT) == 1
    assert total(batches, names.DELIVERIES) == 2
    for peer in (first, second):
        assert all(payload.encode() not in body.lower() for _, body in peer.requests)


def test_summary_after_api_only_publication_keeps_only_trace(tmp_path: Path) -> None:
    with receiver() as peer:
        sent = host_process(
            offline.__name__, "publish_unconfigured", peer.url, str(tmp_path), "job"
        )
        host_process(offline.__name__, "resume", peer.url, str(tmp_path))
    receipt = SendReceipt.model_validate_json(sent.stdout)
    summaries = [
        (record.trace_id, record.span_id)
        for record in log_records(peer.decode())
        if record.body.string_value == ExportEvent.TASK_SUMMARY
    ]
    assert summaries == [(receipt.trace_id.bytes, b"")]
