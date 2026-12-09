"""Names, entries, and targets map to subjects, or are rejected."""

from __future__ import annotations

import re
from collections.abc import Callable

import pytest

from agentmesh.contract.errors import ContractError
from agentmesh.contract.subjects import (
    agent_subject,
    send_pattern,
    subject_pattern,
    target_subject,
)
from tests.contract.cases import (
    INVALID_NAMES,
    MALFORMED_ENTRIES,
    RESERVED_ENTRIES,
    WILDCARD_FIRST_ENTRIES,
)

BOTH_RESOLVERS = pytest.mark.parametrize(
    "resolve",
    [
        pytest.param(send_pattern, id="can_talk_to"),
        pytest.param(subject_pattern, id="listen_to"),
    ],
)


class TestSubjectNaming:
    @pytest.mark.parametrize(
        ("name", "subject"),
        [
            ("coordinator", "agent.coordinator"),
            ("worker-1", "agent.worker-1"),
            ("w_1", "agent.w_1"),
            ("7up", "agent.7up"),
        ],
    )
    def test_agent_name_maps_to_its_subject(self, name: str, subject: str) -> None:
        assert agent_subject(name) == subject

    @pytest.mark.parametrize("name", INVALID_NAMES)
    def test_invalid_name_is_rejected_naming_the_value(self, name: object) -> None:
        with pytest.raises(ContractError, match=re.escape(repr(name))):
            agent_subject(name)

    @pytest.mark.parametrize(
        ("entry", "pattern"),
        [
            pytest.param("worker-1", "agent.worker-1", id="name"),
            pytest.param("*", "agent.*", id="any-agent"),
            pytest.param("agent.worker-1", "agent.worker-1", id="agent-subject"),
            pytest.param("events.build", "events.build", id="subject"),
            pytest.param("events.*.done", "events.*.done", id="one-token-wildcard"),
            pytest.param("events.>", "events.>", id="rest-wildcard"),
        ],
    )
    def test_can_talk_to_entry_resolves(self, entry: str, pattern: str) -> None:
        assert send_pattern(entry) == pattern

    @BOTH_RESOLVERS
    @pytest.mark.parametrize("entry", MALFORMED_ENTRIES)
    def test_malformed_entry_is_rejected(
        self, resolve: Callable[[str], str], entry: object
    ) -> None:
        with pytest.raises(ContractError, match=re.escape(repr(entry))):
            resolve(entry)

    @BOTH_RESOLVERS
    @pytest.mark.parametrize("entry", WILDCARD_FIRST_ENTRIES)
    def test_entry_starting_with_a_wildcard_is_rejected(
        self, resolve: Callable[[str], str], entry: str
    ) -> None:
        with pytest.raises(ContractError):
            resolve(entry)

    @BOTH_RESOLVERS
    @pytest.mark.parametrize("entry", RESERVED_ENTRIES)
    def test_reserved_subject_is_rejected(
        self, resolve: Callable[[str], str], entry: str
    ) -> None:
        with pytest.raises(ContractError):
            resolve(entry)

    @pytest.mark.parametrize(
        ("target", "subject"),
        [
            pytest.param("worker-1", "agent.worker-1", id="name"),
            pytest.param("agent.worker-1", "agent.worker-1", id="agent-subject"),
            pytest.param("events.build.done", "events.build.done", id="subject"),
        ],
    )
    def test_target_resolves_to_its_subject(self, target: str, subject: str) -> None:
        assert target_subject(target) == subject

    @pytest.mark.parametrize("target", ["*", "agent.*", "events.>", "events.*.done"])
    def test_target_with_a_wildcard_is_rejected(self, target: str) -> None:
        with pytest.raises(ContractError):
            target_subject(target)
