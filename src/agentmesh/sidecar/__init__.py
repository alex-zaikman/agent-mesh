"""Serve one agent's private Unix socket over Core NATS.

The trusted host enters agentmesh.sidecar.service.serve with a SpawnContract,
a fresh socket path and matching broker credentials. Once the context opens,
connect the agent's Python bridge or MCP shim using only the socket path.
Exiting the context stops the sidecar and removes the socket.
"""
