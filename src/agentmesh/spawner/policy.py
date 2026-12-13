"""Host-only limits and approved child configurations."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import asdict, dataclass
from uuid import UUID

from agentmesh.contract.subjects import name_token
from agentmesh.contract.team import Action
from agentmesh.runtimes.harness.api import Harness
from agentmesh.spawner.harness import HarnessConfig


@dataclass(frozen=True, kw_only=True)
class ManagementPolicy:
    actions: frozenset[Action]
    profiles: frozenset[str] = frozenset()
    worker_names: frozenset[str] | None = None
    peers: frozenset[str] = frozenset()
    future: frozenset[str] = frozenset()
    max_children: int = 4
    max_depth: int = 1
    max_creations: int = 8
    persistent: bool = False
    child: ManagementPolicy | None = None

    def identity(self) -> str:
        return json.dumps(asdict(self), sort_keys=True, default=sorted)

    def __post_init__(self) -> None:
        for name in self.peers | self.future | (self.worker_names or frozenset()):
            name_token(name)
        if (
            not self.actions <= frozenset(Action)
            or not 0 < self.max_children <= 16
            or not 0 < self.max_creations <= 128
            or not 0 < self.max_depth <= 16
        ):
            raise ValueError("invalid management bounds")
        child = self.child
        if child and not (
            (
                self.worker_names is None
                or child.worker_names is not None
                and child.worker_names <= self.worker_names
            )
            and child.actions <= self.actions
            and child.profiles <= self.profiles
            and child.peers <= self.peers
            and child.future <= self.future
            and child.max_depth <= self.max_depth
            and child.max_children <= self.max_children
            and child.max_creations <= self.max_creations
            and (self.persistent or not child.persistent)
        ):
            raise ValueError("child authority exceeds parent policy")


@dataclass(frozen=True, kw_only=True)
class HarnessProfile:
    harness: str
    configure: Callable[[UUID], HarnessConfig]
    accepts: Callable[[Harness], bool]
