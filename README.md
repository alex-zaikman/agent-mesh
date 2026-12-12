# agent-mesh

**Run AI agents with explicit messaging permissions.** Set `can_talk_to` for
who each agent can message and `listen_to` for where it can receive messages.
A trusted sidecar enforces those rules over NATS and keeps broker credentials
outside the agent sandbox.

Use Python handlers, subprocesses, or MCP harnesses. The project is designed
to run locally and connect to remote deployments over outbound connections.

**Early development.** End-to-end agent spawning is in progress.

### Sidecar configuration

| Environment variable | Default | What it controls |
| --- | --- | --- |
| `AGENTMESH_SIDECAR_INBOX_CAPACITY` | 32 | Queued deliveries per supervised agent. The capacity must be positive. |
| `AGENTMESH_SIDECAR_SOCKET_QUEUE_BYTES` | Maximum wire frame size | Byte budget for each pending send or reply queue on a Unix socket. The budget must fit one maximum-size frame. |

The trusted launcher can pass `SidecarSettings` to set these budgets for an
individual sidecar.

[Development setup](CONTRIBUTING.md#development-setup) · [Security](SECURITY.md) · [MIT license](LICENSE)
