"""Run the shipped examples through their command-line entry points."""

from __future__ import annotations

from pathlib import Path

from tests.toolkit.examples import run_example
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.vendor import DEV_TEAM, PLAY_ENV, REVISED_PATCH, SHIPPED


class TestExamples:
    def test_request_reply_prints_the_workers_response(self) -> None:
        assert (
            run_example("request_reply.py", "--message", "hello mesh") == "HELLO MESH\n"
        )

    def test_clarification_uses_the_last_question_and_the_result_closes_work(
        self,
    ) -> None:
        assert run_example("conversation_rules.py").splitlines() == [
            "requester [request] Write a greeting.  |  replies = question, update, result",
            "worker [question] Who is it for?  |  replies = answer",
            "requester [answer] Ada  |  replies = update, result",
            "worker [result] Hello, Ada!  |  replies = none",
            "requester [thanks] blocked (closed)",
        ]

    def test_dev_team_releases_only_the_patch_the_reviewer_approved(
        self, tmp_path: Path
    ) -> None:
        clients = Harnesses(tmp_path)
        root = tmp_path / "team"

        output = run_example(
            "dev_team.py",
            str(root),
            *("--developer-cli", str(clients.binary)),
            *("--reviewer-cli", str(clients.binary)),
            *("--shim", str(clients.shim)),
            *("--pass-env", PLAY_ENV),
            env={PLAY_ENV: DEV_TEAM},
        )

        # A line prints when its turn ends, so turns that overlap may swap.
        assert (sorted(output.splitlines()), (root / "released.patch").read_text()) == (
            sorted(
                [
                    "developer → release refused (permission)",
                    "developer ← lead [request]",
                    "reviewer ← developer [request]",
                    "developer ← reviewer [changes]",
                    "reviewer ← developer [revision]",
                    "developer ← reviewer [approve]",
                    f"lead ← developer [result] {SHIPPED}",
                ]
            ),
            REVISED_PATCH,
        )
