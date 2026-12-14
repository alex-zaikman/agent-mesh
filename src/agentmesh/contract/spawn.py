"""The spawn contract: who an agent is, what it may send to, and what it hears."""

from __future__ import annotations

from collections.abc import Generator, Iterable, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field

from agentmesh.contract.errors import ContractError, SendRefused
from agentmesh.contract.storage import StateGrant
from agentmesh.contract.subjects import (
    agent_subject,
    matches,
    name_token,
    send_pattern,
    subject_pattern,
    target_subject,
)


@dataclass(frozen=True)
class Subscription:
    """One subject an agent hears, and whether that delivery is kept or shared."""

    subject: str
    queue_group: str | None
    durable: bool


@dataclass(frozen=True)
class SpawnContract:
    """An agent's communication boundary, validated when it is created."""

    name: str
    can_talk_to: Sequence[str] = ()
    listen_to: Sequence[str] = ()
    durable: bool = field(default=False, kw_only=True)
    queue_group: str | None = field(default=None, kw_only=True)
    state: tuple[StateGrant, ...] = field(default=(), kw_only=True, repr=False)
    subject: str = field(init=False, repr=False)
    publish_subjects: tuple[str, ...] = field(init=False, repr=False)
    subscribe_subjects: tuple[str, ...] = field(init=False, repr=False)
    subscriptions: tuple[Subscription, ...] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        grants = tuple(self.state)
        if not all(isinstance(g, StateGrant) for g in grants) or len(
            {g.bucket for g in grants}
        ) != len(grants):
            raise ContractError("invalid or duplicate bucket grant")
        object.__setattr__(self, "state", tuple(sorted(grants, key=lambda g: g.bucket)))
        with _in_field("durable"):
            durable = _require_bool(self.durable)
        with _in_field("name"):
            subject = agent_subject(self.name)
        with _in_field("can_talk_to"):
            can_talk_to = _entries(self.can_talk_to)
            publish = [send_pattern(entry) for entry in can_talk_to]
        with _in_field("listen_to"):
            listen_to = _entries(self.listen_to)
            listen = [subject_pattern(entry) for entry in listen_to]
        subjects = _unique([subject, *listen])
        with _in_field("queue_group"):
            queue_group = _queue_group(
                self.queue_group, durable=durable, listen_subjects=subjects[1:]
            )
        # Frozen: the dataclass sets its own fields through object.__setattr__.
        object.__setattr__(self, "can_talk_to", can_talk_to)
        object.__setattr__(self, "listen_to", listen_to)
        object.__setattr__(self, "durable", durable)
        object.__setattr__(self, "queue_group", queue_group)
        object.__setattr__(self, "subject", subject)
        object.__setattr__(self, "publish_subjects", _unique(publish))
        object.__setattr__(self, "subscribe_subjects", subjects)
        object.__setattr__(
            self,
            "subscriptions",
            _subscriptions(subjects, durable=durable, queue_group=queue_group),
        )

    def require_core(self) -> None:
        """Reject a durable contract at a Core-only entry point."""
        if self.durable:
            raise ContractError("the Core sidecar requires a non-durable contract")

    def send_subject(self, target: str) -> str:
        """Return the subject to publish to, if `can_talk_to` allows `target`."""
        subject = target_subject(target)
        if not any(matches(pattern, subject) for pattern in self.publish_subjects):
            raise SendRefused(f"{self.name!r} may not send to {subject!r}")
        return subject


def _subscriptions(
    subjects: tuple[str, ...], *, durable: bool, queue_group: str | None
) -> tuple[Subscription, ...]:
    inbox, *listening = subjects
    return (
        Subscription(subject=inbox, queue_group=None, durable=durable),
        *(
            Subscription(subject=subject, queue_group=queue_group, durable=durable)
            for subject in listening
        ),
    )


def _queue_group(
    value: object, *, durable: bool, listen_subjects: tuple[str, ...]
) -> str | None:
    if value is None:
        return None
    group = name_token(value)
    count = len(listen_subjects)
    if count == 0:
        raise ContractError("needs a listen subject other than the agent's own inbox")
    if durable and count != 1:
        raise ContractError(
            f"needs exactly one listen subject when deliveries are kept, found {count}"
        )
    return group


def _require_bool(value: object) -> bool:
    if not isinstance(value, bool):
        raise ContractError(f"expected a bool, got {value!r}")
    return value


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
