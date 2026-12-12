# agent-mesh

**Run AI agents with explicit messaging permissions.** Set `can_talk_to` for
where each agent can send and `listen_to` for the subjects it receives. A
trusted sidecar enforces those rules over NATS and keeps broker credentials
outside the agent sandbox.

## Local mesh

Open a mesh with `open_mesh` and a `ServerConfig` that points to a local
`nats-server`. Use
`mesh.spawn` with a `SpawnContract` and a runtime factory. Agents exchange
messages through the bridge, which propagates correlation IDs automatically.
Stop one agent with `await agent.stop()` or exit the mesh to stop them all.

Run Python handlers, subprocesses, or MCP harnesses. See the
[runnable request/reply example](examples/request_reply.py) for a two-agent flow.

## Durable delivery

Enable JetStream in `ServerConfig` and set `durable=True` on recipients.
Reuse the same `store_dir` and agent name across restarts. Offline delivery
starts when the consumer is first provisioned. A broker receipt alone does
not prove that anyone was listening. Workers with the same `queue_group`
share one listen subject and keep separate direct inboxes.

**Finish the turn after sending a request.** Durable agents can call
`wait` only while idle. Handle replies in later turns so two agents can
request work from each other without holding each other's turn open.
The harness saves continuation state keyed by the send receipt's
`message_id`. Respond with `in_reply_to` set to that ID. Several requests
can share a correlation ID.

Python handlers can read `agentmesh.bridge.current_delivery()`. One-shot
children receive JSON in `AGENTMESH_DELIVERY`, and daemon wakes include
`delivery`. Each durable input carries the sender, message ID, delivery
attempt and optional reply reference. On a retry, check prior effects
before repeating them. For example, look up an existing ticket before
creating another. An idle bridge handoff can be acknowledged before the
client processes the message.

[Sidecar settings](src/agentmesh/settings/sidecar.py) control deadlines
and retry delays in seconds, total attempts, storage bytes and subject
roots. Include `agent` and any additional durable roots in `durable_roots`.
Exhausted jobs remain stored. A full stream rejects new storage and reports
a local notice. Core listeners may already have received the send. Check
before resending. Drain pending work or increase capacity to resume intake.

[Development setup](CONTRIBUTING.md#development-setup) ·
[Sidecar settings](src/agentmesh/settings/sidecar.py) ·
[Bridge settings](src/agentmesh/settings/wire.py) ·
[Logging](src/agentmesh/logs/__init__.py) ·
[Security](SECURITY.md) · [MIT license](LICENSE)
