"""Define finite conversations, their next actions and shared task limits."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Any, NewType, Self

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ValidateAs,
    WithJsonSchema,
    WrapSerializer,
    model_validator,
)

from tachles.contract.subjects import NAME_TOKEN
from tachles.contract.wire import Count, WireModel


class Role(StrEnum):
    REQUESTER = "requester"
    RESPONDER = "responder"


class Kind(StrEnum):
    """Message kinds used by the built-in conversations."""

    NOTICE = "notice"
    REQUEST = "request"
    QUESTION = "question"
    ANSWER = "answer"
    UPDATE = "update"
    RESULT = "result"
    REVISION = "revision"
    ACCEPT = "accept"


CustomKind = NewType("CustomKind", str)


def _kind(value: str) -> Kind | CustomKind:
    return Kind(value) if value in Kind else CustomKind(value)


def _name(value: str) -> str:
    if not NAME_TOKEN.fullmatch(value):
        raise ValueError("invalid name")
    return value


def _distinct(choices: Sequence[MessageKind]) -> tuple[MessageKind, ...]:
    if len(set(choices)) != len(choices):
        raise ValueError("duplicate choice")
    return tuple(choices)


MAX_KIND_LENGTH = 64

type Name = Annotated[
    str, Field(strict=True, max_length=MAX_KIND_LENGTH), AfterValidator(_name)
]
type MessageKind = Annotated[Kind | CustomKind, ValidateAs(Name, _kind)]
type Choices = Annotated[
    Sequence[MessageKind], Field(min_length=1, max_length=32), AfterValidator(_distinct)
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
    kind: MessageKind
    target: str


Actions = Annotated[tuple[Action, ...], Field(strict=False)]


@dataclass(frozen=True)
class Decision:
    status: Status
    kinds: tuple[MessageKind, ...] = ()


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
    name: Name
    start: MessageKind
    rules: FrozenMap[MessageKind, FrozenMap[Role, Choices]]
    end: Choices
    limits: FrozenMap[MessageKind, Limit] = Field(
        default_factory=dict, validate_default=True
    )

    @model_validator(mode="after")
    def validate_graph(self) -> Self:
        ends = set(self.end)
        known = self.rules.keys() | ends
        if self.rules.keys() & ends:
            raise ValueError("endings cannot have outgoing rules")
        if self.start not in known or self.limits.keys() - known:
            raise ValueError("unknown start or limit")
        if Role.REQUESTER in self.rules.get(self.start, {}):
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

    @property
    def one_way(self) -> bool:
        return self.start in self.end

    def evaluate(
        self, current: MessageKind, counts: Mapping[MessageKind, int], role: Role
    ) -> Decision:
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


def _closed_grant(value: object) -> object:
    """Require every conversation field when a nested grant arrives as JSON."""
    if isinstance(value, dict):
        missing = [name for name in Conversation.model_fields if name not in value]
        if missing:
            raise ValueError(f"missing fields: {', '.join(missing)}")
    return value


def _inline_schema(node: object, defs: Mapping[str, Any]) -> object:
    """Replace local `$ref` values so nested maps stay on the grant record."""
    if isinstance(node, dict):
        ref = node.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            resolved = _inline_schema(defs[ref.removeprefix("#/$defs/")], defs)
            extra = {
                key: _inline_schema(value, defs)
                for key, value in node.items()
                if key != "$ref"
            }
            if isinstance(resolved, dict):
                return {**resolved, **extra}
            return resolved
        return {key: _inline_schema(value, defs) for key, value in node.items()}
    if isinstance(node, list):
        return [_inline_schema(item, defs) for item in node]
    return node


def _grant_record_schema() -> dict[str, Any]:
    """Describe a nested grant as a closed conversation record, including limits."""
    generated = Conversation.model_json_schema(mode="serialization")
    defs = generated.pop("$defs")
    record = _inline_schema(generated, defs)
    if not isinstance(record, dict):
        raise TypeError("conversation schema must be an object")
    record["required"] = list(Conversation.model_fields)
    record["additionalProperties"] = False
    return record


HeldGrant = Annotated[
    Conversation | None,
    BeforeValidator(_closed_grant),
    WithJsonSchema(
        {"anyOf": [_grant_record_schema(), {"type": "null"}]},
        mode="serialization",
    ),
]


def _reachable(
    graph: dict[MessageKind, set[MessageKind]], start: set[MessageKind]
) -> set[MessageKind]:
    seen = set(start)
    pending = list(start)
    while pending:
        for node in graph[pending.pop()] - seen:
            seen.add(node)
            pending.append(node)
    return seen


class Terminal(StrEnum):
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    EXPIRED = "expired"
    EXHAUSTED = "exhausted"
