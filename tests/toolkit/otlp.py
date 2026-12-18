"""Run isolated hosts against a loopback OTLP receiver."""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
    ExportLogsServiceRequest,
)
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceRequest,
)
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
)
from opentelemetry.proto.logs.v1.logs_pb2 import LogRecord

from agentmesh.telemetry import names
from tests.toolkit.processes import HUNG_TEST_GUARD

type Batch = (
    ExportTraceServiceRequest | ExportMetricsServiceRequest | ExportLogsServiceRequest
)


def host_process(
    module: str, argument: str, endpoint: str
) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    result = subprocess.run(
        [sys.executable, "-m", module, argument],
        env=dict(
            env,
            OTEL_EXPORTER_OTLP_ENDPOINT=endpoint,
            OTEL_EXPORTER_OTLP_TIMEOUT="1",
            NO_PROXY="127.0.0.1",
        ),
        check=False,
        capture_output=True,
        text=True,
        timeout=HUNG_TEST_GUARD,
    )
    assert result.returncode == 0, result.stderr
    return result


@dataclass
class Receiver:
    url: str
    requests: list[tuple[str, bytes]] = field(default_factory=list)

    def decode(self) -> list[Batch]:
        types = {
            "traces": ExportTraceServiceRequest,
            "metrics": ExportMetricsServiceRequest,
            "logs": ExportLogsServiceRequest,
        }
        return [
            types[path.split("/")[-1]].FromString(body) for path, body in self.requests
        ]


@contextmanager
def receiver() -> Generator[Receiver]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            peer.requests.append(
                (self.path, self.rfile.read(int(self.headers["Content-Length"])))
            )
            self.send_response(200)
            self.send_header("Content-Type", "application/x-protobuf")
            self.end_headers()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        peer = Receiver(f"http://127.0.0.1:{server.server_port}")
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield peer
        finally:
            server.shutdown()
            thread.join()


def log_records(batches: Sequence[Batch]) -> list[LogRecord]:
    return [
        log
        for b in batches
        if isinstance(b, ExportLogsServiceRequest)
        for r in b.resource_logs
        for scope in r.scope_logs
        for log in scope.log_records
    ]


def check_example(output: str, shared: Receiver, logs: Receiver | None = None) -> None:
    identity, exchange = output.splitlines()
    assert exchange == "hello → HELLO"
    paths = {path for path, _ in shared.requests}
    expected = {"/ingest/v1/traces", "/ingest/v1/metrics"}
    if logs:
        assert {path for path, _ in logs.requests} == {"/separate/logs"}
    else:
        expected.add("/ingest/v1/logs")
    assert paths == expected
    batches = shared.decode() + (logs.decode() if logs else [])
    spans = [
        span
        for b in batches
        for r in getattr(b, "resource_spans", ())
        for scope in r.scope_spans
        for span in scope.spans
    ]
    records = log_records(batches)
    delivery = [
        metric
        for b in batches
        for r in getattr(b, "resource_metrics", ())
        if any(
            a.key == "service.name" and a.value.string_value == "review-team"
            for a in r.resource.attributes
        )
        for scope in r.scope_metrics
        for metric in scope.metrics
        if metric.name == names.DELIVERIES
    ]
    assert any(
        s.trace_id.hex() == identity and s.name == names.TASK_START for s in spans
    )
    assert any(log.trace_id.hex() == identity for log in records)
    assert sum(point.as_int for m in delivery for point in m.sum.data_points) >= 2
    print(
        f"{identity} matched trace and log, {names.DELIVERIES} observed, paths {sorted(paths)}, split logs {logs is not None}"
    )
