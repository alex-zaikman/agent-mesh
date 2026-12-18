"""Match decoded OTLP signals to receipts observed through the agent bridge."""

from collections.abc import Sequence
from uuid import UUID

from opentelemetry.proto.trace.v1.trace_pb2 import Span

from agentmesh.telemetry import names
from tests.toolkit.otlp import Batch, metrics_named, trace_spans


def message_span(
    batches: Sequence[Batch], name: str, message: UUID, conversation: UUID | None = None
) -> Span:
    expected = {names.MESSAGE: str(message)}
    if conversation is not None:
        expected[names.CONVERSATION] = str(conversation)
    (match,) = (
        span
        for span in trace_spans(batches, names.SCOPE)
        if span.name == name
        and expected.items()
        <= {a.key: a.value.string_value for a in span.attributes}.items()
    )
    return match


def assert_child(child: Span, parent: Span) -> None:
    assert (child.trace_id, child.parent_span_id) == (parent.trace_id, parent.span_id)


def total(batches: Sequence[Batch], counter: str) -> int:
    """The host exports cumulative counters, including a final shutdown collection."""
    return max(
        sum(point.as_int for point in metric.sum.data_points)
        for metric in metrics_named(batches, counter)
    )
