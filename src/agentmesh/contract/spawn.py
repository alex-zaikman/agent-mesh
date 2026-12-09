"""The spawn contract: who an agent is, what it may send to, what it hears."""

from __future__ import annotations

from collections.abc import Generator, Iterable, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field

from agentmesh.contract.errors import ContractError, SendRefused
from agentmesh.contract.subjects import (
    agent_subject,
    matches,
    send_pattern,
    subject_pattern,
    target_subject,
)


@dataclass(frozen=True)
class SpawnContract:
    """An agent's communication boundary, validated when it is created."""

    name: str
    can_talk_to: Sequence[str] = ()
    listen_to: Sequence[str] = ()
    subject: str = field(init=False, repr=False)
    publish_subjects: tuple[str, ...] = field(init=False, repr=False)
    subscribe_subjects: tuple[str, ...] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        with _in_field("name"):
            subject = agent_subject(self.name)
        with _in_field("can_talk_to"):
            can_talk_to = _entries(self.can_talk_to)
            publish = [send_pattern(entry) for entry in can_talk_to]
        with _in_field("listen_to"):
            listen_to = _entries(self.listen_to)
            listen = [subject_pattern(entry) for entry in listen_to]
        # Frozen: the dataclass sets its own fields through object.__setattr__.
        object.__setattr__(self, "can_talk_to", can_talk_to)
        object.__setattr__(self, "listen_to", listen_to)
        object.__setattr__(self, "subject", subject)
        object.__setattr__(self, "publish_subjects", _unique(publish))
        object.__setattr__(self, "subscribe_subjects", _unique([subject, *listen]))

    def send_subject(self, target: str) -> str:
        """Return the subject to publish to, if `can_talk_to` allows `target`."""
        subject = target_subject(target)
        if not any(matches(pattern, subject) for pattern in self.publish_subjects):
            raise SendRefused(f"{self.name!r} may not send to {subject!r}")
        return subject


def _entries(value: Iterable[str]) -> tuple[str, ...]:
    if isinstance(value, str):
        raise ContractError(f"expected a list of entries, got the string {value!r}")
    try:
        return tuple(value)
    except TypeError as error:
        raise ContractError(f"expected a list of entries, got {value!r}") from error


def _unique(subjects: Iterable[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(subjects))


@contextmanager
def _in_field(name: str) -> Generator[None]:
    try:
        yield
    except ContractError as error:
        raise ContractError(f"{name}: {error}") from error
