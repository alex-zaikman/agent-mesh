# agent-mesh

**A lightweight layer for spawning agents and wiring how they talk to each
other: explicit communication boundaries over NATS, local-first and
remote-ready.**

[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

> [!NOTE]
> Early development. The packages are built one at a time, and agents cannot
> be spawned yet; this README describes the target.

## What it is

agent-mesh spawns agents and declares, at spawn time, who each one may talk
to and what it listens to. It then enforces those boundaries at runtime. It
does not prescribe prompts, roles, or business logic: an agent can be an
in-process async handler, a CLI or coding harness, a background daemon, or a
guest in a MicroVM.

## Design

| Layer | Choice |
|---|---|
| Message bus | Core NATS (`nats-server`): pub/sub, wildcards, queue groups, request–reply |
| Persistence and shared state | NATS JetStream: durable streams, work queues, acks, Key-Value, Object Store |
| Spawner and policy | Python (`nats-py`) |
| Agent bridge | A persistent sidecar per agent, reached over a thin stdio MCP shim, Unix socket, or vsock |
| Isolation (optional) | One MicroVM per untrusted agent |
| Human steering (optional) | A chat bridge such as Slack Socket Mode |

### The spawn contract

Each agent is spawned with:

- `name`: its handle on the bus. It receives on `agent.<name>`.
- `can_talk_to`: the agents or subjects it may send to.
- `listen_to`: extra subjects, channels, or queues it subscribes to.
- `durable` / `queue_group`: ephemeral Core NATS or persisted JetStream
  delivery.

The sidecar checks every send against `can_talk_to`. For untrusted agents,
broker-level NATS permissions mirror the contract, so the boundary holds even
if the agent is compromised.

### The sidecar

The sidecar runs on the trusted host, outside the agent's sandbox. It holds
the NATS connection and credentials, enforces the contract, wakes the agent
when a message arrives (process spawn, daemon hook, or a blocking
`wait_for_message`), keeps a single-flight turn lock, sends JetStream
heartbeats during long turns, and stops message loops. NATS credentials and
master secrets never enter the agent's sandbox; the sidecar injects only
short-lived, scoped task credentials.

### Connect a harness over MCP

Install the `agent-mesh[mcp]` extra. Register `agent-mesh-mcp` as a stdio
server with arguments `["--socket", "/path/to/agent.sock"]`, using the Unix
socket assigned by the launcher. The launcher supplies role instructions
separately.

- `send_message` accepts a target, a text payload, and an optional `done`
  flag. It returns the message ID or a tool error if the sidecar refuses it.
- `wait_for_message` returns the next envelope. The timeout is in seconds.
  Pass zero to poll, omit it for an indefinite wait, or pass a finite value
  below your harness's tool deadline. An expired wait returns a null message.

Python clients can use `agentmesh.bridge.client.connect` without the MCP
extra. The sidecar socket schema is available as
`agentmesh.contract.protocol.wire_schema()`.

### Task credential journal

Set `AGENTMESH_DATABASE_URL` or pass a SQLAlchemy URL to
`agentmesh.database.journal.open_journal`. Use `sqlite:///agentmesh.db`
for local development. For PostgreSQL, install `agent-mesh[postgres]` and use
a `postgresql+psycopg` URL for the gateway’s journal database or schema. To
control pool size, connection options, or TLS in application code, pass a
configured SQLAlchemy `Engine` with transactions enabled.

Open the journal with a context manager before starting supervisor workers.
Pass the journal to the credential adapter and end its context after workers
stop. The caller manages the lifetime of any engine it supplies. Set
`AGENTMESH_OPENSHELL_RPC_TIMEOUT` to configure the adapter’s per-call timeout
in seconds. It defaults to 30.

### Topologies

Point-to-point, broadcast channels with replay, load-balanced worker pools,
sequential pipelines, scatter–gather, and shared KV state, all over one
connection. Runs on one local server for development and reaches remote
hubs through outbound-only connections or NATS leaf nodes, with no inbound
ports.

## Development

Setup, commands, and the agent skills this repository ships are described in
[CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT. See [LICENSE](LICENSE).
