"""Subject patterns match whole tokens, as NATS wildcards do."""

from __future__ import annotations

import pytest

from agentmesh.contract.subjects import matches


class TestSubjectMatching:
    @pytest.mark.parametrize(
        ("pattern", "subject", "expected"),
        [
            pytest.param("events.build", "events.build", True, id="exact"),
            pytest.param("events.build", "events.deploy", False, id="other-literal"),
            pytest.param(
                "events.build", "events.build.done", False, id="literal-is-not-prefix"
            ),
            pytest.param("events.*", "events.build", True, id="one-token"),
            pytest.param(
                "events.*.done", "events.build.done", True, id="one-token-inside"
            ),
            pytest.param(
                "events.*", "events.build.done", False, id="one-token-not-two"
            ),
            pytest.param("events.*", "events", False, id="one-token-not-none"),
            pytest.param("events.>", "events.build", True, id="rest-one-token"),
            pytest.param(
                "events.>", "events.build.done", True, id="rest-several-tokens"
            ),
            pytest.param("events.>", "events", False, id="rest-not-none"),
            pytest.param("team.*", "teamx.a", False, id="whole-token-only"),
            pytest.param("team.a", "team.ab", False, id="no-substring"),
            pytest.param("events.Build", "events.build", False, id="case-sensitive"),
        ],
    )
    def test_pattern_matches_whole_tokens(
        self, pattern: str, subject: str, expected: bool
    ) -> None:
        assert matches(pattern, subject) is expected
