"""Spawn agents and enforce who they may talk to, over NATS."""

from tachles.spawner.declare import AskError as AskError
from tachles.spawner.declare import Team as Team
from tachles.spawner.declare import ask as ask
from tachles.spawner.declare import claude as claude
from tachles.spawner.declare import codex as codex
from tachles.spawner.declare import cursor as cursor
from tachles.spawner.placement import microvm as microvm

__all__ = ["AskError", "Team", "ask", "claude", "codex", "cursor", "microvm"]
