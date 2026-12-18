<img src="https://raw.githubusercontent.com/alex-zaikman/agent-mesh/be78764877855f16ce5a7a9d4611f277cc97aab5/assets/chip-middleman.png" width="112" align="right" alt="Chip Middleman, a little computer in a crooked tie">

# agent-mesh

Run a team of AI agents on your machine and decide **who can message whom**.
Write agents as Python handlers, run them as subprocesses, or connect MCP
clients. A trusted sidecar checks every send against the rules you set.

## Try two agents locally

Use a fresh virtual environment on Linux x86-64 or Apple silicon macOS
with CPython 3.14.10 or later, excluding 3.15.0 and 3.15.1.
You need internet access for installation and setup. The demo runs
offline without Docker, a model or an API key.

```sh
python -m pip install agent-mesh-kit
agent-mesh setup
agent-mesh demo
```

You should see **`hello → HELLO`**.

Setup downloads and verifies NATS. The demo starts a local server,
sends `hello` from one agent to another, prints the worker’s reply and
shuts everything down.

If pip finds no matching package, check `python --version`. Run
`agent-mesh setup` again to repair a damaged installation. To use your
own executable, skip setup and pass `--nats-server /path/to/nats-server`
to `agent-mesh demo`.

## Keep a reviewer in the loop

Suppose a writer can send drafts to a reviewer, and only the reviewer
can pass them to a publisher. Define those permissions in Python with
the `agentmesh` import.

```python
from agentmesh.spawner import SpawnContract

writer = SpawnContract("writer", can_talk_to=("reviewer",))
reviewer = SpawnContract("reviewer", can_talk_to=("writer", "publisher"))
publisher = SpawnContract("publisher")
```

If the writer tries to send a draft straight to the publisher, the
sidecar refuses it. [Conversation rules](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/CONVERSATIONS.md) let
the reviewer request changes or accept the draft and close the exchange.
Enable durable delivery when work needs to survive a restart.

## Observe your agents

The mesh carries `trace_id` through sends and replies automatically, even
with export off. Search local logs by that ID or follow a draft from writer
to reviewer in a trace viewer. To group several tasks, start them inside
`with trace_scope():` from `agentmesh.telemetry`. Use `task_id` to distinguish
them and inspect delivery times, retries and refusals.

Metrics show active tasks, delivery latency and reported
token usage. Set `jetstream_metrics=True` on `open_mesh` for backlog and
delivery advisories.

Install `agent-mesh-kit[otel]`, set `OTEL_EXPORTER_OTLP_ENDPOINT` to your
OTLP/HTTP receiver and call `configure_telemetry(service_name="review-team")`
before opening the mesh. The [runnable example](https://github.com/alex-zaikman/agent-mesh/blob/c1543ffc56373870373d09d8587c26109ce37791/examples/telemetry.py)
prints a trace ID to find in both traces and logs.

Send directly to [Grafana Cloud](https://grafana.com/docs/grafana-cloud/send-data/otlp/send-data-otlp/)
or [self-hosted SigNoz](https://signoz.io/docs/ingestion/self-hosted/overview/),
or route through an [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/configuration/)
to your own storage. Your backend handles retention, queries and dashboards.
Mesh telemetry excludes prompts, message bodies and credentials. Keep exporter
secrets on the host. Agent-authored telemetry requires a separate opt-in endpoint.

## Explore the examples

The base install runs Python agents. Install `agent-mesh-kit[mcp]` for
the `agent-mesh-mcp` command or `agent-mesh-kit[slack]` for Slack integration.

- Read the [two-agent exchange](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/src/agentmesh/spawner/demo.py) or
  [send your own message](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/examples/request_reply.py).
- See how agents [discover teammates and permitted destinations](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/examples/team.py).
- Meet [Chip Middleman](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/examples/manager.py), the Slack manager
  pictured above. He brings questions, approvals and results back to
  the original thread. [Get his avatar](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/assets/chip-middleman.png).
- On Apple silicon, [run a turn in a fresh Linux VM](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/CONTRIBUTING.md#microvm-setup).

[Installation and optional integrations](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/CONTRIBUTING.md#running-an-installed-package) · [Security](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/SECURITY.md) · [MIT license](https://github.com/alex-zaikman/agent-mesh/blob/be78764877855f16ce5a7a9d4611f277cc97aab5/LICENSE)
