"""Subject vocabulary: how names become subjects and how patterns match.

Follows NATS subject semantics: subjects are case-sensitive, tokens are
separated by dots, and wildcards match whole tokens only.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated
from uuid import UUID

from pydantic import AfterValidator, StrictStr

from tachles.contract.errors import ContractError

SEPARATOR = "."
ONE_TOKEN = "*"
REST = ">"
AGENT_PREFIX = "agent"
MESH_STREAM = "TACHLES"
TASK_HISTORY_MARKER = 1
TASK_HISTORY_EMPTY = 0


def stream_subjects(roots: Sequence[str]) -> list[str]:
    return [SEPARATOR.join((root, REST)) for root in roots]


def covered(subject: str, roots: Sequence[str]) -> bool:
    return subject.partition(SEPARATOR)[0] in roots


# The rules as grammars, always applied with `fullmatch`. An explicit ASCII
# class: `\w`, `str.isalnum`, or a `$` anchor would let look-alike Unicode
# letters or a trailing newline through. Not starting with `$` or `_` keeps
# the reserved subjects out of reach.
_NAME = r"[A-Za-z0-9][A-Za-z0-9_-]*"
_DOT, _ONE, _REST = map(re.escape, (SEPARATOR, ONE_TOKEN, REST))

NAME_TOKEN = re.compile(_NAME)
# A name first, then names or `*`, and `>` only as the last of two or more.
PATTERN = re.compile(
    rf"{_NAME}(?:{_DOT}(?:{_NAME}|{_ONE}))*{_DOT}(?:{_NAME}|{_ONE}|{_REST})"
)
# Two or more names and no wildcard: a subject a send may name.
CONCRETE_SUBJECT = re.compile(rf"{_NAME}(?:{_DOT}{_NAME})+")


def _agent_name(value: str) -> str:
    if NAME_TOKEN.fullmatch(value) is None:
        raise ValueError("not a valid agent name")
    return value


type AgentName = Annotated[StrictStr, AfterValidator(_agent_name)]


def name_token(value: object) -> str:
    """Return `value` when it is one name token."""
    return _require(
        NAME_TOKEN,
        value,
        "a valid name: ASCII letters, digits, '-' and '_', starting with a letter or digit",
    )


def relay_subject(source: str, destination: str) -> str:
    return SEPARATOR.join(("relay", "v1", name_token(source), name_token(destination)))


def agent_subject(name: str) -> str:
    """Return the subject an agent named `name` receives on."""
    return _in_agent_space(name_token(name))


def agent_recipient(subject: str) -> str | None:
    prefix, _, name = subject.partition(SEPARATOR)
    if prefix == AGENT_PREFIX and name and SEPARATOR not in name:
        return name
    return None


def subject_pattern(entry: str) -> str:
    """Return `entry` if it is a subject pattern a contract may hold."""
    return _require(
        PATTERN,
        entry,
        "a subject pattern: two or more dot-separated tokens, starting with a name,"
        f" with {ONE_TOKEN!r} for one token and {REST!r} only last",
    )


def send_pattern(entry: str) -> str:
    """Resolve a `can_talk_to` entry: an agent name, `*`, or a subject pattern."""
    text = _text(entry)
    if SEPARATOR in text:
        return subject_pattern(text)
    if text == ONE_TOKEN:
        return _in_agent_space(ONE_TOKEN)
    return agent_subject(text)


def target_subject(target: str) -> str:
    """Resolve a send target, an agent name or a subject, to its subject."""
    text = _text(target)
    if SEPARATOR not in text:
        return agent_subject(text)
    return _require(
        CONCRETE_SUBJECT, text, "a send target: a name or a subject without wildcards"
    )


def matches(pattern: str, subject: str) -> bool:
    """Tell whether a valid `pattern` matches a concrete `subject`."""
    pattern_tokens = pattern.split(SEPARATOR)
    tokens = subject.split(SEPARATOR)
    match pattern_tokens:
        case [*head, last] if last == REST:
            return len(tokens) > len(head) and _tokens_match(head, tokens)
        case _:
            return len(tokens) == len(pattern_tokens) and _tokens_match(
                pattern_tokens, tokens
            )


def _tokens_match(pattern_tokens: Sequence[str], tokens: Sequence[str]) -> bool:
    return all(
        wanted in (ONE_TOKEN, token) for wanted, token in zip(pattern_tokens, tokens)
    )


def _require(grammar: re.Pattern[str], value: object, what: str) -> str:
    text = _text(value)
    if grammar.fullmatch(text) is None:
        raise ContractError(f"{text!r} is not {what}")
    return text


def _in_agent_space(token: str) -> str:
    return SEPARATOR.join((AGENT_PREFIX, token))


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise ContractError(f"{value!r} is not a string")
    return value


class ConsumerEvent(StrEnum):
    MAX_DELIVERIES = "MAX_DELIVERIES"
    NAKED = "MSG_NAKED"
    TERMINATED = "MSG_TERMINATED"


CONSUMER_ADVISORIES = tuple(
    f"$JS.EVENT.ADVISORY.CONSUMER.{event}.*.*" for event in ConsumerEvent
)


@dataclass(frozen=True, slots=True)
class TaskSubjects:
    """Keep authority outside agent patterns and the work stream."""

    mesh: UUID

    @property
    def stream(self) -> str:
        return f"TACHLES_TASKS_{self.mesh.hex}"

    @property
    def root(self) -> str:
        return f"_TACHLES.{self.mesh.hex}"

    @property
    def prefix(self) -> str:
        return f"{self.root}.tasks"

    @property
    def marker(self) -> str:
        return f"{self.root}.init"

    @property
    def pattern(self) -> str:
        return f"{self.prefix}.{ONE_TOKEN}"

    def task(self, task_id: UUID) -> str:
        return f"{self.prefix}.{task_id.hex}"
