"""Observe a local exchange using the otel extra and agent-mesh setup.

Run python examples/telemetry.py with an OTLP/HTTP receiver listening on
127.0.0.1:4318. Set OTEL_EXPORTER_OTLP_ENDPOINT for another receiver.
To route logs separately, set OTEL_EXPORTER_OTLP_LOGS_ENDPOINT to the full
URL including /v1/logs. Use separate signal credentials for distinct hosts.

Expect hello → HELLO and a trace ID. Search for that ID in traces and logs.
Inspect agentmesh.deliveries for the review-team service in metrics.
Batch queues default to 2048 spans and 2048 logs. Adjust OTEL_BSP_MAX_QUEUE_SIZE
and OTEL_BLRP_MAX_QUEUE_SIZE together with their MAX_EXPORT_BATCH_SIZE settings.
Watch error.type=queue_full on otel.sdk.processor.span.processed and
otel.sdk.processor.log.processed. The helper caps metric series per instrument.
Hosts installing their own SDK choose their own limits.
See https://opentelemetry.io/docs/collector/configuration/ for routing.
"""

import asyncio
import os
import sys
from pathlib import Path

from agentmesh.broker.installer import ready_server
from agentmesh.spawner.demo import exchange
from agentmesh.spawner.telemetry import configure_telemetry

if __name__ == "__main__":
    os.environ.setdefault("OTEL_PYTHON_SDK_INTERNAL_METRICS_ENABLED", "true")
    configure_telemetry(service_name="review-team")
    executable = Path(sys.argv[1]) if len(sys.argv) > 1 else ready_server()
    answer = asyncio.run(
        exchange(
            executable, "hello", on_receipt=lambda receipt: print(receipt.trace_id.hex)
        )
    )
    print("hello →", answer)
