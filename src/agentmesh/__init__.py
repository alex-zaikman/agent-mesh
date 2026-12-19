"""Spawn agents and enforce who they may talk to, over NATS."""

from agentmesh.spawner.declare import AskError as AskError
from agentmesh.spawner.declare import Team as Team
from agentmesh.spawner.declare import ask as ask

__all__ = ["AskError", "Team", "ask"]
