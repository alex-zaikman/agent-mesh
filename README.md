![Tachles: three agents follow a message along a direct line, and the receiver winks.](https://raw.githubusercontent.com/alex-zaikman/tachles/ce8af86b04437a3a28d37673c412c433b5898021/assets/tachles.gif)

# Tachles

Run a team of AI agents on your machine and decide **who can message whom**.
Write agents as Python handlers, run them as subprocesses, or connect MCP
clients. A trusted sidecar checks every send against the rules you set.
Approved decisions and the reasons behind them live in
[knowledge](https://github.com/alex-zaikman/knowledge).

## Try two agents locally

Use a fresh virtual environment on Linux x86-64 or Apple silicon macOS
with CPython 3.14.10 or later, excluding 3.15.0 and 3.15.1.
You need internet access for installation and setup. The demo runs
offline without Docker, a model or an API key.

```sh
python -m pip install tachles
tachles setup
tachles demo
```

You should see **`hello → HELLO`**.

<img src="https://raw.githubusercontent.com/alex-zaikman/tachles/ce8af86b04437a3a28d37673c412c433b5898021/assets/docs/tachles-reply-600x300.png" width="300" alt="Two agents exchange packets on parallel outbound and return routes.">

Setup downloads and verifies NATS. The demo starts a local server,
sends `hello` from one agent to another, prints the worker’s reply and
shuts everything down.

If pip finds no matching package, check `python --version`. Run
`tachles setup` again to repair a damaged installation. To use your
own executable, skip setup and pass `--nats-server /path/to/nats-server`
to `tachles demo`.

## Keep a reviewer in the loop

Suppose a writer can send drafts to a reviewer, and only the reviewer
can pass them to a publisher. Define those permissions in Python.

```python
from tachles.spawner import SpawnContract

writer = SpawnContract("writer", can_talk_to=("reviewer",))
reviewer = SpawnContract("reviewer", can_talk_to=("writer", "publisher"))
publisher = SpawnContract("publisher")
```

If the writer tries to send a draft straight to the publisher, the
sidecar refuses it. [Conversation rules](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/CONVERSATIONS.md) let
the reviewer request changes or accept the draft and close the exchange.
Enable durable delivery when work needs to survive a restart.
The [review team example](https://github.com/alex-zaikman/tachles/blob/main/examples/review_team.py)
runs this pattern with three Python functions, and the
[dev team example](https://github.com/alex-zaikman/tachles/blob/main/examples/dev_team.py)
with a Codex developer and a Claude Code reviewer.

<p>
  <img src="https://raw.githubusercontent.com/alex-zaikman/tachles/ce8af86b04437a3a28d37673c412c433b5898021/assets/docs/tachles-allowed-600x300.png" width="32%" alt="Allowed: an open padlock lets a message pass to the next agent.">
  <img src="https://raw.githubusercontent.com/alex-zaikman/tachles/ce8af86b04437a3a28d37673c412c433b5898021/assets/docs/tachles-blocked-600x300.png" width="32%" alt="Refused: a closed red padlock stops a packet between two agents.">
  <img src="https://raw.githubusercontent.com/alex-zaikman/tachles/ce8af86b04437a3a28d37673c412c433b5898021/assets/docs/tachles-queued-600x300.png" width="32%" alt="Durable: three red packets wait in line between two agents.">
</p>

## Observe your agents

The mesh propagates `trace_id` automatically. Search local logs by that ID
even with export off. In a trace viewer, follow a draft from writer to
reviewer and inspect retries and refusals. Use `task_id` to separate tasks
that share a trace. Metrics show active tasks, delivery latency and reported
token usage. Pass `jetstream_metrics=True` to `open_mesh` for backlog and
delivery advisories.

Install `tachles[otel]`, set `OTEL_EXPORTER_OTLP_ENDPOINT` to your
OTLP/HTTP receiver and call `configure_telemetry(service_name="review-team")`
before opening the mesh.

Follow the **[telemetry integration guide](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/TELEMETRY.md)**
to run the [example](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/examples/telemetry.py)
with Grafana and Prometheus, connect Grafana Cloud or self-hosted SigNoz,
or route data through an OpenTelemetry Collector.

Your backend controls retention, queries and dashboards. Mesh telemetry
excludes prompts, message bodies and credentials. Keep exporter secrets
on the host. Agent-authored telemetry requires separate opt-in.

## Explore the examples

The base install runs Python agents. Install `tachles[mcp]` for
the `tachles-mcp` command or `tachles[slack]` for Slack integration.

- Read the [two-agent exchange](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/src/tachles/spawner/demo.py) or
  [send your own message](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/examples/request_reply.py).
- See how agents [discover teammates and permitted destinations](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/examples/team.py).
- Run the [Slack manager](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/examples/manager.py). It brings questions, approvals and
  results back to the original thread. [Get its avatar](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/assets/avatars/tachles-got-it-512.png).
- On Apple silicon, [run a turn in a fresh Linux VM](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/CONTRIBUTING.md#microvm-setup).

![](https://raw.githubusercontent.com/alex-zaikman/tachles/ce8af86b04437a3a28d37673c412c433b5898021/assets/docs/tachles-divider-1600x240.png)

[Installation and optional integrations](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/CONTRIBUTING.md#running-an-installed-package) · [Security](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/SECURITY.md) · [MIT license](https://github.com/alex-zaikman/tachles/blob/ce8af86b04437a3a28d37673c412c433b5898021/LICENSE)
