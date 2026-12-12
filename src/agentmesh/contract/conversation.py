"""Define finite conversations, their next actions and shared task limits."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Literal, Self

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    WrapSerializer,
    model_validator,
)

from agentmesh.contract.subjects import NAME_TOKEN
from agentmesh.contract.wire import Count, WireModel

type Role = Literal["requester", "responder"]


def _name(value: str) -> str:
    if not NAME_TOKEN.fullmatch(value):
        raise ValueError("invalid name")
    return value


def _distinct(choices: Sequence[str]) -> tuple[str, ...]:
    if len(set(choices)) != len(choices):
        raise ValueError("duplicate choice")
    return tuple(choices)


MAX_KIND_LENGTH = 64

type Kind = Annotated[
    str, Field(strict=True, max_length=MAX_KIND_LENGTH), AfterValidator(_name)
]
type Choices = Annotated[
    Sequence[Kind], Field(min_length=1, max_length=32), AfterValidator(_distinct)
]
type FrozenMap[K, V] = Annotated[
    Mapping[K, V],
    AfterValidator(MappingProxyType),
    WrapSerializer(lambda value, serialize: serialize(dict(value))),
]
type Limit = Annotated[Count, Field(gt=0)]


class Status(StrEnum):
    READY = "ready"
    WAITING = "waiting"
    CLOSED = "closed"
    EXHAUSTED = "exhausted"


class Action(WireModel):
    kind: Kind
    target: str


Actions = Annotated[tuple[Action, ...], Field(strict=False)]


@dataclass(frozen=True)
class Decision:
    status: Status
    kinds: tuple[str, ...] = ()


class Budget(BaseModel):
    """Bound branch depth, logical deliveries and elapsed seconds."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", strict=True, allow_inf_nan=False
    )
    hops: Count = 16
    turns: Limit = 32
    timeout: float = Field(default=3600.0, gt=0)

    def resolve(self, override: Budget | None, ceiling: Budget) -> Budget:
        values = self.model_dump()
        if override is not None:
            values.update(override.model_dump(exclude_unset=True))
        for key, limit in ceiling.model_dump().items():
            if values[key] > limit:
                raise ValueError(f"{key} exceeds mesh ceiling")
        return Budget(**values)


DEFAULT_CEILING = Budget(hops=64, turns=256, timeout=86400)


class Conversation(BaseModel):
    """Describe who may send which kinds after the last accepted kind."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    name: Kind
    start: Kind
    rules: FrozenMap[Kind, FrozenMap[Role, Choices]]
    end: Choices
    limits: FrozenMap[Kind, Limit] = Field(default_factory=dict, validate_default=True)

    @model_validator(mode="after")
    def validate_graph(self) -> Self:
        ends = set(self.end)
        known = self.rules.keys() | ends
        if self.rules.keys() & ends:
            raise ValueError("endings cannot have outgoing rules")
        if self.start not in known or self.limits.keys() - known:
            raise ValueError("unknown start or limit")
        if "requester" in self.rules.get(self.start, {}):
            raise ValueError("only the responder can answer the opener")
        forward = {key: set() for key in known}
        backward = {key: set() for key in known}
        for key, row in self.rules.items():
            if not row:
                raise ValueError(f"empty rule for {key}")
            for role, choices in row.items():
                for choice in choices:
                    if choice not in known:
                        raise ValueError(
                            f"unknown choice {choice} in rules.{key}.{role}"
                        )
                    forward[key].add(choice)
                    backward[choice].add(key)
        if (
            _reachable(forward, {self.start}) != known
            or _reachable(backward, ends) != known
        ):
            raise ValueError("every kind must be reachable and lead to an ending")
        return self

    def evaluate(self, current: str, counts: Mapping[str, int], role: Role) -> Decision:
        if current in self.end:
            return Decision(Status.CLOSED)
        available = {
            actor: tuple(
                kind
                for kind in choices
                if kind not in self.limits or counts.get(kind, 0) < self.limits[kind]
            )
            for actor, choices in self.rules[current].items()
        }
        if choices := available.get(role):
            return Decision(Status.READY, choices)
        return Decision(Status.WAITING if any(available.values()) else Status.EXHAUSTED)


def _reachable(graph: dict[str, set[str]], start: set[str]) -> set[str]:
    seen = set(start)
    pending = list(start)
    while pending:
        for node in graph[pending.pop()] - seen:
            seen.add(node)
            pending.append(node)
    return seen
