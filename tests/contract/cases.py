"""Input tables shared by the contract tests: values the rules must reject."""

from __future__ import annotations

import pytest

from agentmesh.contract.wire import WireModel
from tests.toolkit.messages import REMOVED, wire_line

INVALID_NAMES = [
    pytest.param("", id="empty"),
    pytest.param("a.b", id="dot"),
    pytest.param("a*", id="one-token-wildcard"),
    pytest.param("a>", id="rest-wildcard"),
    pytest.param("a b", id="space"),
    pytest.param("a\tb", id="tab"),
    pytest.param("worker\n", id="trailing-newline"),
    pytest.param("$JS", id="leading-dollar"),
    pytest.param("_INBOX", id="leading-underscore"),
    pytest.param("-a", id="leading-hyphen"),
    pytest.param("wоrker", id="cyrillic-o"),
    pytest.param("café", id="accented-letter"),
    pytest.param("w１", id="full-width-digit"),
    pytest.param(None, id="none"),
    pytest.param(7, id="int"),
]

MALFORMED_ENTRIES = [
    pytest.param("worker_*", id="name-glob"),
    pytest.param("a..b", id="empty-token"),
    pytest.param("a.", id="empty-last-token"),
    pytest.param(".a", id="empty-first-token"),
    pytest.param("a.>.b", id="rest-wildcard-not-last"),
    pytest.param("a.b*", id="wildcard-inside-token"),
    pytest.param("a.b c", id="space"),
    pytest.param(None, id="none"),
    pytest.param(7, id="int"),
]

WILDCARD_FIRST_ENTRIES = [">", "*.updates", "*.>"]

RESERVED_ENTRIES = ["$JS.API.>", "$SYS.>", "$KV.config.>", "_INBOX.>"]

# Bytes no wire decoder may accept, whatever it expects.
MALFORMED_BYTES = [
    pytest.param(b"", id="empty"),
    pytest.param(b"\xff\xfe", id="not-utf8"),
    pytest.param(b"{", id="not-json"),
    pytest.param(b"[]", id="array"),
    pytest.param(b"null", id="null"),
    pytest.param(b'"text"', id="string"),
    pytest.param(b"[" * 100_000 + b"]" * 100_000, id="nested-100000-deep"),
]


def missing_each_field(
    message: WireModel, *values: object
) -> list[pytest.ParameterSet]:
    """Return a row per field of `message`: its wire line without that field."""
    name = type(message).__name__
    return [
        pytest.param(
            wire_line(message, **{field: REMOVED}), *values, id=f"{name}-{field}"
        )
        for field in type(message).model_fields
    ]
