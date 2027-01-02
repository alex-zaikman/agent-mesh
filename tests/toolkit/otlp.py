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
from opentelemetry.proto.metrics.v1.metrics_pb2 import Metric
from opentelemetry.proto.trace.v1.trace_pb2 import Span

from tachles.telemetry import names
from tests.toolkit.processes import HUNG_TEST_GUARD

type Batch = (
    ExportTraceServiceRequest | ExportMetricsServiceRequest | ExportLogsServiceRequest
)


def host_process(
    module: str, argument: str, endpoint: str, *extra: str
) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_")}
    return subprocess.run(
        [sys.executable, "-m", module, argument, *extra],
        env=dict(
            env,
            OTEL_EXPORTER_OTLP_ENDPOINT=endpoint,
            OTEL_EXPORTER_OTLP_TIMEOUT="1",
            NO_PROXY="127.0.0.1",
        ),
        check=True,
        capture_output=True,
        text=True,
        timeout=HUNG_TEST_GUARD,
    )


@dataclass
class Receiver:
    url: str
    requests: list[tuple[str, bytes]] = field(default_factory=list)

    @property
    def paths(self) -> set[str]:
        return {path for path, _ in self.requests}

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
def receiver(*, status: int = 200) -> Generator[Receiver]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            peer.requests.append(
                (self.path, self.rfile.read(int(self.headers["Content-Length"])))
            )
            self.send_response(status)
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


def trace_spans(batches: Sequence[Batch], scope_name: str | None = None) -> list[Span]:
    return [
        span
        for batch in batches
        if isinstance(batch, ExportTraceServiceRequest)
        for resource in batch.resource_spans
        for scope in resource.scope_spans
        if scope_name is None or scope.scope.name == scope_name
        for span in scope.spans
    ]


def task_traces(batches: Sequence[Batch]) -> set[str]:
    return {
        span.trace_id.hex()
        for span in trace_spans(batches)
        if span.name == names.TASK_START
    }


def metrics_named(
    batches: Sequence[Batch], name: str, service: str | None = None
) -> list[Metric]:
    return [
        metric
        for batch in batches
        if isinstance(batch, ExportMetricsServiceRequest)
        for resource in batch.resource_metrics
        if service is None
        or any(
            attribute.key == names.SERVICE and attribute.value.string_value == service
            for attribute in resource.resource.attributes
        )
        for scope in resource.scope_metrics
        for metric in scope.metrics
        if metric.name == name
    ]


def deliveries(batches: Sequence[Batch], service: str) -> int:
    return sum(
        point.as_int
        for metric in metrics_named(batches, names.DELIVERIES, service)
        for point in metric.sum.data_points
    )
