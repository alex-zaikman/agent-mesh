"""Subject vocabulary: how names become subjects and how patterns match.

Follows NATS subject semantics: subjects are case-sensitive, tokens are
separated by dots, and wildcards match whole tokens only.
"""

from __future__ import annotations

import re

from agentmesh.contract.errors import ContractError

SEPARATOR = "."
ONE_TOKEN = "*"
REST = ">"
AGENT_PREFIX = "agent"

# An explicit ASCII class, matched in full: `\w`, `str.isalnum`, or a `$`
# anchor would let look-alike Unicode letters or a trailing newline through.
# Not starting with `$` or `_` keeps the reserved subjects out of reach.
NAME_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")


def agent_subject(name: str) -> str:
    """Return the subject an agent named `name` receives on."""
    return _in_agent_space(_name_token(name))


def subject_pattern(entry: str) -> str:
    """Return `entry` if it is a subject pattern a contract may hold."""
    first, *rest = _text(entry).split(SEPARATOR)
    if not rest:
        raise ContractError(f"{entry!r} is not a subject: it needs two or more tokens")
    if not _is_name_token(first):
        raise ContractError(f"{entry!r} must start with a name, not {first!r}")
    for position, token in enumerate(rest, start=1):
        if not _is_pattern_token(token, last=position == len(rest)):
            raise ContractError(f"{entry!r} has an invalid token {token!r}")
    return entry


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
    tokens = subject_pattern(text).split(SEPARATOR)
    if ONE_TOKEN in tokens or REST in tokens:
        raise ContractError(f"{text!r} is not a send target: it has a wildcard")
    return text


def matches(pattern: str, subject: str) -> bool:
    """Tell whether a valid `pattern` matches a concrete `subject`."""
    pattern_tokens = pattern.split(SEPARATOR)
    subject_tokens = subject.split(SEPARATOR)
    for index, token in enumerate(pattern_tokens):
        if token == REST:
            return len(subject_tokens) > index
        if index == len(subject_tokens):
            return False
        if token not in (ONE_TOKEN, subject_tokens[index]):
            return False
    return len(pattern_tokens) == len(subject_tokens)


def _name_token(value: str) -> str:
    text = _text(value)
    if not _is_name_token(text):
        raise ContractError(
            f"{text!r} is not a valid name: use ASCII letters, digits, '-' and '_',"
            " starting with a letter or digit"
        )
    return text


def _is_name_token(text: str) -> bool:
    return NAME_TOKEN.fullmatch(text) is not None


def _is_pattern_token(token: str, *, last: bool) -> bool:
    return _is_name_token(token) or token == ONE_TOKEN or (last and token == REST)


def _in_agent_space(token: str) -> str:
    return SEPARATOR.join((AGENT_PREFIX, token))


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise ContractError(f"{value!r} is not a string")
    return value
