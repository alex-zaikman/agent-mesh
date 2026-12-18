"""Run the shipped examples through their command-line entry points."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tests.toolkit.examples import run_example
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.vendor import (
    DEV_TEAM,
    FIRST_PATCH,
    PLAY_ENV,
    REVISED_PATCH,
    SHIPPED,
)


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

    def test_review_team_publishes_only_through_the_reviewer(self) -> None:
        assert run_example("review_team.py", "--draft", "Hello, Ada!") == (
            "writer → publisher refused: permission\n"
            "published: Hello, Ada!\n"
            "reviewer: approved\n"
        )

    def test_dev_team_prints_each_message_and_releases_the_approved_patch(
        self, tmp_path: Path
    ) -> None:
        clients = Harnesses(tmp_path)
        root = tmp_path / "team"

        output = run_example(
            "dev_team.py",
            str(root),
            *("--pass-env", PLAY_ENV),
            env={
                "PATH": clients.path_with(codex=clients.binary, claude=clients.binary),
                PLAY_ENV: DEV_TEAM,
            },
        )

        # Release and the developer are woken concurrently after the approval.
        assert (sorted(output.splitlines()), (root / "released.patch").read_text()) == (
            sorted(
                [
                    "developer (codex)    ✗ release              permission",
                    (
                        "lead                 → developer (codex)    request   "
                        "Add a function that reverses a string, with a test."
                    ),
                    f"developer (codex)    → reviewer (claude)    request   {FIRST_PATCH}",
                    "reviewer (claude)    → developer (codex)    changes   add a test",
                    f"developer (codex)    → reviewer (claude)    revision  {REVISED_PATCH}",
                    f"reviewer (claude)    → release              notice    {REVISED_PATCH}",
                    "reviewer (claude)    → developer (codex)    approve   approved",
                    f"developer (codex)    → lead                 result    {SHIPPED}",
                    "",
                    f"result: {SHIPPED}",
                    f"released: {root / 'released.patch'}",
                ]
            ),
            REVISED_PATCH,
        )

    def test_dev_team_stops_when_a_cli_turn_fails(self, tmp_path: Path) -> None:
        clients = Harnesses(tmp_path)
        failing = Path(shutil.which("false") or "/usr/bin/false")

        with pytest.raises(subprocess.CalledProcessError) as stopped:
            run_example(
                "dev_team.py",
                str(tmp_path / "team"),
                env={"PATH": clients.path_with(codex=failing, claude=clients.binary)},
            )

        assert (stopped.value.stdout, stopped.value.stderr) == (
            (
                "developer (codex)    ✗ release              permission\n"
                "lead                 → developer (codex)    request   "
                "Add a function that reverses a string, with a test.\n"
            ),
            (
                "developer: turn_failed (RuntimeError). "
                "Check that the CLI can reach its provider with --pass-env.\n"
            ),
        )
