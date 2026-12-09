"""Input tables shared by the contract tests: values the rules must reject."""

from __future__ import annotations

import pytest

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
