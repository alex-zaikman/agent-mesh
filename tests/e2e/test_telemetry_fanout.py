"""Two reviewers share one request but can answer only their own branch."""

from collections import Counter
from typing import TYPE_CHECKING

from opentelemetry.proto.trace.v1.trace_pb2 import Status as SpanStatus

from agentmesh.bridge import Reason, Status
from agentmesh.logs.events import ExportEvent
from agentmesh.telemetry import names
from tests.toolkit.exported import assert_child, message_span, total
from tests.toolkit.otlp import Receiver, log_records, trace_spans

if TYPE_CHECKING:
    from tests.toolkit.fanout import Fanout

pytest_plugins = ["tests.toolkit.fanout"]
type Reviews = tuple[Fanout, Receiver]


def test_each_review_returns_on_its_own_branch(reviews: Reviews) -> None:
    run, _ = reviews
    opening = run.opening
    assert Counter(run.publications) == Counter(
        r.receipt.message_id for r in run.reviews
    )
    assert len({r.request.conversation_id for r in run.reviews}) == 2
    assert {r.result.sender for r in run.reviews} == {"left", "right"}
    for review in run.reviews:
        branch = review.request.conversation_id
        assert review.text == run.draft
        assert review.result.status == Status.CLOSED
        assert review.result.task_id == review.request.task_id == opening.task_id
        assert (
            review.result.in_reply_to == review.request.message_id == opening.message_id
        )
        assert review.result.conversation_id == branch
        assert (
            review.result.message_id
            == review.receipt.message_id
            == review.replay.message_id
        )
        assert review.receipt.trace_id == review.replay.trace_id == opening.trace_id


def test_export_links_each_reply_to_the_correct_worker(reviews: Reviews) -> None:
    run, peer = reviews
    opening = run.opening
    batches = peer.decode()
    published = message_span(batches, f"send {run.route}", opening.message_id)
    assert published.trace_id == opening.trace_id.bytes
    for review in run.reviews:
        branch = review.request.conversation_id
        received = message_span(
            batches, f"process {run.route}", opening.message_id, branch
        )
        reply = message_span(
            batches, "send agent.owner", review.result.message_id, branch
        )
        delivered = message_span(
            batches, "process agent.owner", review.result.message_id, branch
        )
        assert_child(received, published)
        assert_child(reply, received)
        assert_child(delivered, reply)
    assert total(batches, names.SENT) == 1 + len(run.publications)
    assert total(batches, names.DELIVERIES) == len(run.reviews) + len(run.publications)
    assert all(run.draft.encode() not in body for _, body in peer.requests)


def test_crossed_reply_is_refused_on_a_separate_trace(reviews: Reviews) -> None:
    run, peer = reviews
    batches = peer.decode()
    denied = run.crossed
    assert denied.code == Reason.UNKNOWN
    assert denied.task_id is None
    assert denied.trace_id != run.opening.trace_id
    (failure,) = (
        s
        for s in trace_spans(batches, names.SCOPE)
        if s.trace_id == denied.trace_id.bytes
    )
    assert not failure.parent_span_id
    assert failure.status.code == SpanStatus.STATUS_CODE_ERROR
    assert total(batches, names.REFUSALS) == 1
    (decision,) = (
        log
        for log in log_records(batches)
        if log.body.string_value == ExportEvent.CONVERSATION_DECISION
        and any(
            a.key == "operation_id" and a.value.string_value == str(denied.operation_id)
            for a in log.attributes
        )
    )
    assert (decision.trace_id, decision.span_id) == (failure.trace_id, failure.span_id)
