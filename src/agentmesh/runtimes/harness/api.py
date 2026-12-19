"""Version one CLI adapter contract."""

from __future__ import annotations

import inspect
import json
from abc import ABC, abstractmethod
from collections.abc import Callable, Generator, Mapping
from contextlib import AbstractAsyncContextManager, contextmanager
from dataclasses import dataclass
from importlib.metadata import entry_points
from pathlib import Path
from typing import Annotated, ClassVar, TypedDict

from pydantic import BaseModel, ConfigDict, Field

from agentmesh.contract.trace import DeliveryContext

type ModelName = Annotated[str, Field(pattern=r"^[^\s-]\S*$", max_length=256)]


@dataclass(frozen=True)
class Launch:
    name: str
    role: str
    executable: Path
    workspace: Path
    config_dir: Path
    env: Mapping[str, str]
    shim: tuple[str, ...]
    tools: tuple[str, ...]
    trust_workspace: bool = False
    agent_telemetry_endpoint: str | None = None
    skills: bool = False

    def mcp_config(self) -> str:
        return json.dumps(
            {"mcpServers": {"mesh": {"command": self.shim[0], "args": self.shim[1:]}}}
        )


# OTLP integer measurements are signed 64-bit values.
_MEASUREMENT_LIMIT = 1 << 63


class TokenUsage(TypedDict, total=False):
    input_tokens: int
    output_tokens: int
    cached_input_tokens: int


def _tokens(raw: object) -> TokenUsage:
    usage: TokenUsage = {}
    if not isinstance(raw, dict):
        return usage
    for key in ("input_tokens", "output_tokens", "cached_input_tokens"):
        value = raw.get(key)
        if key == "cached_input_tokens" and value is None:
            value = raw.get("cache_read_input_tokens")
        if type(value) is int and 0 <= value < _MEASUREMENT_LIMIT:
            usage[key] = value
    return usage


def _cost(raw: object) -> float | None:
    if type(raw) is not int and type(raw) is not float:
        return None
    return float(raw) if 0 <= raw < _MEASUREMENT_LIMIT else None


@dataclass(frozen=True)
class TurnResult:
    session: str
    usage: TokenUsage
    cost: float | None = None

    def __post_init__(self) -> None:
        """Discard malformed measurements without losing the provider session."""
        object.__setattr__(self, "usage", _tokens(self.usage))
        object.__setattr__(self, "cost", _cost(self.cost))


@dataclass(frozen=True)
class Command:
    arguments: Callable[[str | None], tuple[str, ...]]
    read_session: Callable[[bytes], TurnResult]
    encode_input: Callable[[DeliveryContext, str], bytes] | None = None
    server_args: tuple[str, ...] | None = None
    propagate: bool = False
    telemetry_env: Mapping[str, str] | None = None


class Harness(BaseModel, ABC):
    # The CLI's usual name on PATH, if it has one.
    command: ClassVar[str | None] = None
    workspace_files: ClassVar[tuple[Path, ...]] = ()
    profile_dirs: ClassVar[tuple[tuple[str, str], ...]] = ()
    model_config = ConfigDict(
        frozen=True,
        strict=True,
        extra="forbid",
        hide_input_in_errors=True,
        allow_inf_nan=False,
    )

    @abstractmethod
    def bind(self, launch: Launch) -> AbstractAsyncContextManager[Command]: ...


def load_harness(name: str) -> type[Harness]:
    matches = tuple(entry_points(group="agent_mesh.harnesses.v1", name=name))
    if len(matches) != 1:
        raise ValueError("expected exactly one installed harness")
    cls = matches[0].load()
    if (
        not isinstance(cls, type)
        or not issubclass(cls, Harness)
        or inspect.isabstract(cls)
    ):
        raise TypeError("invalid harness entry point")
    return cls


def result_session(output: bytes) -> TurnResult:
    result = json.loads(output)
    if (
        result.get("type") != "result"
        or result.get("is_error") is not False
        or result.get("subtype", "success") != "success"
    ):
        raise ValueError("CLI turn failed")
    return TurnResult(
        result["session_id"], result.get("usage") or {}, result.get("total_cost_usd")
    )


@contextmanager
def private_file(path: Path, text: str) -> Generator[None]:
    with path.open("x", encoding="utf-8") as stream:
        try:
            path.chmod(0o600)
            stream.write(text)
            stream.flush()
            yield
        finally:
            path.unlink(missing_ok=True)
