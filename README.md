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

[Development setup](CONTRIBUTING.md#development-setup) ·
[Sidecar settings](src/agentmesh/settings/sidecar.py) ·
[Bridge settings](src/agentmesh/settings/wire.py) ·
[Logging](src/agentmesh/logs/__init__.py) ·
[Security](SECURITY.md) · [MIT license](LICENSE)
