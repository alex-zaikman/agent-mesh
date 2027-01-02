# Observe an agent mesh

![Three agents watch a packet cross the full width of a transit map.](assets/headers/tachles-readme-1600x400.png)

Start with a task receipt. Its `trace_id` follows the request through sends,
deliveries and replies even when export is off. Search local logs for that
ID. If several tasks share a trace, use `task_id` to isolate one.

| Goal | Start here |
| --- | --- |
| Investigate a guest failure | [Diagnose a local MicroVM turn](#diagnose-a-local-microvm-turn) |
| Follow a request and reply on a laptop | [Try Grafana locally](#try-grafana-locally) |
| Use a managed or self-hosted backend | [Configure the host](#configure-the-host) |
| Send metrics to your Prometheus server | [Route metrics to Prometheus](#route-metrics-to-prometheus) |
| Investigate latency, retries and usage | [Build a dashboard](#build-a-dashboard) |

The mesh sends OTLP over HTTP using binary Protobuf. Your backend stores the
data and controls retention and access. Grafana lets you query those stores.

## Try Grafana locally

This walkthrough uses Docker and the [Grafana development stack](https://grafana.com/docs/opentelemetry/docker-lgtm/).
It includes a collector, Grafana, Tempo for traces, Loki for logs and a
Prometheus data source for metrics. The ports below are local to your machine.
The container is temporary and its data disappears when you stop it.

```sh
docker run -d --rm --name mesh-grafana \
  -p 127.0.0.1:3000:3000 -p 127.0.0.1:4318:4318 \
  grafana/otel-lgtm:0.44.0
docker logs -f mesh-grafana
```

Wait for the services to report ready, then press Ctrl+C to leave the log
view. Open [Grafana](http://127.0.0.1:3000). In a fresh Python environment
that meets the [package requirements](README.md#try-two-agents-locally),
save [the example](examples/telemetry.py) as `telemetry.py`. Start with a
clean shell without existing OTLP endpoints or credentials.

```sh
python -m pip install 'tachles[otel]'
tachles setup
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
python telemetry.py
```

Expect a different 32-digit hexadecimal ID on each run and the same reply.

```text
1e3db4b3485bf32198fe3247f8edcbc9
hello → HELLO
```

In Grafana, open **Explore** and select the last 15 minutes. Allow a few
seconds for ingestion. Switch data sources to answer three questions.

**Did the worker reply?** Select **Tempo**, choose **Trace ID** and paste the
printed ID. Expand the messaging spans. Look for this chain alongside any
database operations.

```text
Mesh.start_task
└── send agent.worker
    └── process agent.worker
        └── send agent.requester
            └── process agent.requester
```

**What decisions did the mesh make?** Select **Loki** and run this LogQL
query in Code mode, replacing the example ID with yours. Look for
`conversation decision`, `delivery decision` and `task summary`.

```logql
{service_name="review-team"} | trace_id="1e3db4b3485bf32198fe3247f8edcbc9"
```

**How much work ran?** Select **Prometheus** and run this instant query.
A fresh run should show **2** deliveries, one request and one reply. Metrics
aggregate many tasks. Use the service label to filter them.

```promql
sum(tachles_deliveries_total{job="review-team"})
```

Keep the container running for the next examples. When finished, run
`docker stop mesh-grafana`.

## Configure the host

Install the `otel` extra and call the helper once in the trusted host process,
before `open_mesh`. Use a stable service name for the application. If the
host already installs OpenTelemetry providers, configure export there and
skip this helper.

```python
from tachles.spawner.telemetry import configure_telemetry

configure_telemetry(service_name="review-team")
```

Handlers can read `tachles.bridge.current_trace_id()`. To group multiple
task openings in one trace, import `trace_scope` from `tachles.telemetry`
and start the tasks inside `with trace_scope():`. Each task keeps its own ID.

### Set log levels independently

The host helper exports approved mesh events at `INFO` and above. Set
`TACHLES_LOG_OTLP_LEVEL=WARNING` to reduce that volume. This also removes
routine task events from log searches. Traces and metrics are unaffected.

For local stderr, call `tachles.logs.configure.configure()`. It defaults
to `WARNING` and JSON. Set `TACHLES_LOG_LEVEL=DEBUG` for local debugging
or `TACHLES_LOG_FORMAT=text` for plain text. Neither changes OTLP output.
Set these variables before startup. A host that owns its own logging
handlers controls their levels directly.

### Choose a destination

| Destination | Configuration |
| --- | --- |
| [Grafana Cloud](https://grafana.com/docs/grafana-cloud/send-data/otlp/send-data-otlp/) | Get the OTLP endpoint and HTTP headers from your stack's OpenTelemetry connection details. Inject them as `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_HEADERS` in the host environment. |
| [Self-hosted SigNoz](https://signoz.io/docs/ingestion/self-hosted/overview/) | Point the host at the SigNoz collector's OTLP/HTTP receiver. Use `http://127.0.0.1:4318` when it runs on the same host with that port published. |
| [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/configuration/) | Configure separate traces, logs and metrics pipelines. Use this route for centralized filtering, retries or forwarding to several stores. |

The [OTLP exporter settings](https://opentelemetry.io/docs/specs/otel/protocol/exporter/)
distinguish two kinds of URL. The shared endpoint is a base URL. The SDK
appends `/v1/traces`, `/v1/logs` or `/v1/metrics`. A signal-specific endpoint
is a **complete URL** and overrides the base for that signal.

For example, to route only logs to a second collector, use the following
settings with both collectors running.

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=http://127.0.0.1:5318/v1/logs
```

Keep credentials on the trusted host. A shared header can follow a signal
to its override URL. When destinations differ, leave the shared headers
unset and configure `OTEL_EXPORTER_OTLP_TRACES_HEADERS`,
`OTEL_EXPORTER_OTLP_LOGS_HEADERS` and `OTEL_EXPORTER_OTLP_METRICS_HEADERS`
only for the receivers that need them. Use HTTPS for remote receivers.

## Route metrics to Prometheus

The Grafana walkthrough already includes a metrics store. Use this optional
route for a separate [Prometheus OTLP receiver](https://prometheus.io/docs/guides/opentelemetry/).
The host pushes metrics outbound. No scrape endpoint is needed on the mesh.

Keep the Grafana stack running for traces and logs. In a fresh shell, use
the same Python environment and directory.

```sh
docker run -d --rm --name mesh-prometheus \
  -p 127.0.0.1:9090:9090 prom/prometheus:v3.17.0 \
  --config.file=/etc/prometheus/prometheus.yml \
  --storage.tsdb.path=/prometheus --web.enable-otlp-receiver
```

Wait for [Prometheus readiness](http://127.0.0.1:9090/-/ready), then run
the example again.

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://127.0.0.1:9090/api/v1/otlp/v1/metrics
python telemetry.py
```

Run the delivery query above in [Prometheus](http://127.0.0.1:9090/query).
The built-in Grafana data source still points at its original store. To
view the separate server in Grafana, [add a Prometheus data source](https://grafana.com/docs/grafana/latest/datasources/prometheus/configure/)
using a URL reachable **from Grafana**. Inside a container, `127.0.0.1`
refers to that container. For Grafana running directly on the same host,
the query URL is `http://127.0.0.1:9090`.

When done, unset `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` and run
`docker stop mesh-prometheus`.

## Build a dashboard

Start with a table of sends by route. The example produces one row for
each direction. The queries use the default Prometheus name translation
in the examples above. Other backends may retain dotted OTLP names or
map `service.name` to a different label.

```promql
sum by (tachles_sender, tachles_recipient) (
  tachles_messages_sent_total{job="review-team"}
)
```

For a long-running service, add two time-series panels. Each `rate` needs
at least two samples in the five-minute window. A single short demo run can
leave the panels empty.

**Deliveries per second**

```promql
sum(rate(tachles_deliveries_total{job="review-team"}[5m]))
```

**Mean delivery duration in seconds**

```promql
sum(rate(tachles_delivery_duration_seconds_sum{job="review-team"}[5m]))
/
sum(rate(tachles_delivery_duration_seconds_count{job="review-team"}[5m]))
```

Use these native signals to investigate changes in the panels.

| Question | Where to look |
| --- | --- |
| Is work backing up? | Compare `tachles.tasks.active` with `tachles.jetstream.consumer.pending` and `tachles.jetstream.consumer.ack_pending`. For a JetStream mesh, pass `jetstream_metrics=True` to `open_mesh` on a host with metrics configured. |
| Why did a message repeat? | Check `tachles.redeliveries`, then inspect `tachles.delivery.attempt` on process spans. JetStream observation also exposes negative acknowledgements, terminations and maximum deliveries through `tachles.jetstream.advisories`. |
| Why was a send refused? | Group `tachles.refusals` by `error.type`. Inspect the failed send and its destination in the trace. |
| Which agents use the most tokens? | Group `tachles.tokens` by `tachles.agent` and `tachles.direction`. Check the delivery span for reported `tachles.turn.cost_usd`. Missing measurements mean unknown usage. Cached tokens can overlap input tokens. |

JetStream gauges add up matching stream and consumer names across live
meshes in the same host process. Use separate processes with distinct
service names when you need per-mesh totals.

## Diagnose a local MicroVM turn

Use the stock harness image and configure export on the trusted host before
starting the mesh. The host observes provider responses and guest status.
It needs no agent exporter or inbound port.

1. Find the process spans with the receipt's `tachles.task.id`. Group by
   `tachles.recipient` and `messaging.message.id`. A durable redelivery keeps
   that message ID. Check `tachles.delivery.attempt` and `tachles.turn.id`
   (the allocation UUID returned by `active_turn_id`).
2. Inspect `tachles.provider.contact` events. Each provider has separate flags
   for admission, connection, connection failure, rejection, success and gaps.
   A successful HTTP response or a WebSocket response terminal sets `success`.
   HTTP errors and streamed errors set `rejected`. The first
   upstream HTTP error appears as `http.response.status_code`, even after a
   later success. An upgrade alone says nothing about model completion.
3. Read `tachles.provider.response` events in the span. The response ordinal
   is local to the allocation. Count a repeated export of that tuple once.
   `tachles.provider.tool_requests` and its per-kind fields count requests.
   A wrapper call may contain multiple actions. Only the guard decides which
   actions run. Raw IDs, tool names, arguments, results, prompts, credentials
   and guest output are excluded.
4. Check `tachles.guest.phase`, `tachles.guest.outcome` and
   `tachles.guest.reason`. A child exit gives a relay category without CLI
   stderr. A team member ending silently reports `no_reply` and is acknowledged.
   `tachles.guest.cleanup_unresolved` marks uncertain cleanup independently.

For example, a 404 followed by HTTP success and a child failure on attempt 1
shows that the provider was reachable and the guest failed during exchange.
If attempt 2 completes, keep both allocations' observed usage. A bridge failure
with no recorded contact cannot establish that a provider request failed.

Codex Responses was observed over compressed WebSocket and Claude Messages
over gzip-compressed SSE. The host also understands Responses SSE and JSON
responses. WebSocket decoding needs the `otel` extra. Read reported token
counts in `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens` and
`gen_ai.usage.cache_read.input_tokens`. Codex cached input overlaps input.
Claude reports cache reads and cache writes separately from ordinary input.
Writes appear on response events as `gen_ai.usage.cache_creation.input_tokens`.
The `tachles.tokens` counter already includes observed MicroVM tokens.

A missing measurement is unknown. An explicit zero is measured.
`tachles.provider.partial` flags gaps such as interrupted streams, unknown
formats or observation limits. Missing tool evidence leaves known token
totals intact. If a replay changes a count, the response event and counter
keep the first measurement. The delivery span omits the disputed total.

Parsing is bounded per allocation (1 MiB per
message, 16 MiB decoded, 8,192 records, four simultaneous decoders, 64
responses and 256 tool identifiers). Each JSON response, WebSocket frame
or SSE block counts as a record, including keepalives. Forwarding continues beyond these
limits. Sampling, host loss before export or a failed collector can hide an
entire attempt. These signals cannot establish billing or authorize replay.

## Troubleshooting

- **No data.** Verify the host can reach the OTLP/HTTP receiver. Grafana's
  web port and the OTLP/gRPC port cannot receive this helper's HTTP exports.
  Check signal-specific overrides and receiver authentication.
- **A trace ID exists but the backend has no trace.** IDs also exist when
  export is off. Check provider setup, sampling, the time range and exporter
  errors. Bounded queues can drop data while a receiver is unavailable.
- **No message text.** Mesh telemetry excludes prompts, message bodies and
  credentials. Agent-authored telemetry is a separate opt-in for supported
  harnesses. Give it a separate receiver and review its contents and access
  policy independently. The host checks receiver names, literal loopback
  addresses and ports locally. Make sure DNS aliases and proxies also route
  agent data to a separate destination.
