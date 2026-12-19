"""Only mesh-owned engines export queries and sanitized failures."""

from collections import Counter

from opentelemetry.proto.trace.v1.trace_pb2 import Status

from agentmesh.telemetry import names
from tests.toolkit.otelhost import queries, run_host
from tests.toolkit.otlp import receiver, trace_spans


def test_owned_query_errors_are_sanitized() -> None:
    with receiver() as peer:
        run_host(queries, peer.url)
    assert all(b"private_" not in body for _, body in peer.requests)
    batches = peer.decode()
    parents = {
        (span.trace_id, span.span_id): span.name
        for span in trace_spans(batches, names.SCOPE)
    }
    assert "borrowed" in parents.values()
    outcomes = Counter()
    for span in trace_spans(batches, names.DB_SCOPE):
        owner = parents[span.trace_id, span.parent_span_id]
        failed = span.status.code == Status.STATUS_CODE_ERROR
        outcomes[owner, failed] += 1
        assert span.name == "SELECT"
        assert not span.events
        expected = {names.DB_SYSTEM: "sqlite"}
        if failed:
            expected[names.ERROR] = "database"
        assert {a.key: a.value.string_value for a in span.attributes} == expected

    assert outcomes == Counter(
        (owner, failed) for owner in ("first", "second") for failed in (True, False)
    )
