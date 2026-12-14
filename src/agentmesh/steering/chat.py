"""Exchange private, ordered owner messages with a trusted host."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from decimal import Decimal
from time import time_ns
from typing import Protocol


def now() -> Decimal:
    """Return Unix seconds in the same units as chat ordering keys."""
    return Decimal(time_ns()) / 10**9


@dataclass(frozen=True)
class Request:
    actor: str
    event: str
    thread: str
    text: str
    order: Decimal


@dataclass(frozen=True)
class Reply(Request):
    """A reply cannot open a job."""


@dataclass(frozen=True)
class Decision:
    actor: str
    thread: str
    card: str
    token: str
    approve: bool


@dataclass(frozen=True)
class Post:
    id: str
    order: Decimal


@dataclass(frozen=True)
class Update:
    text: str


@dataclass(frozen=True)
class Question(Update):
    """The next owner reply may answer this question."""


@dataclass(frozen=True)
class Approval(Update):
    live: Callable[[], bool]
    token: str


type Input = Request | Reply | Decision
type Output = Update | Question | Approval


class Chat(Protocol):
    @property
    def started_at(self) -> Decimal:
        """Start of this intake session, before any input can be queued."""
        ...

    def inputs(self) -> AsyncIterator[Input]: ...
    async def post(self, thread: str, message: Output) -> Post: ...
