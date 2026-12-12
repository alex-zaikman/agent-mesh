# agent-mesh

**Run AI agents with explicit messaging permissions.** Set `can_talk_to` for
who each agent can message and `listen_to` for where it can receive messages.
A trusted sidecar enforces those rules over NATS and keeps broker credentials
outside the agent sandbox.

Use Python handlers, subprocesses, or MCP harnesses. The project is designed
to run locally and connect to remote deployments over outbound connections.

**Early development.** End-to-end agent spawning is in progress.

[Development setup](CONTRIBUTING.md#development-setup) · [Security](SECURITY.md) · [MIT license](LICENSE)
