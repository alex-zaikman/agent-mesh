"""Spawn agents and enforce who they may talk to, over NATS."""

from agentmesh.spawner.declare import AskError as AskError
from agentmesh.spawner.declare import Team as Team
from agentmesh.spawner.declare import ask as ask
from agentmesh.spawner.declare import claude as claude
from agentmesh.spawner.declare import codex as codex
from agentmesh.spawner.declare import cursor as cursor
from agentmesh.spawner.placement import microvm as microvm

__all__ = ["AskError", "Team", "ask", "claude", "codex", "cursor", "microvm"]
