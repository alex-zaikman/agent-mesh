"""Run the shipped examples through their command-line entry points."""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from agentmesh.runtimes.harness.cursor import Cursor
from tests.paths import REPO_ROOT
from tests.toolkit.examples import example_command, run_example, run_example_result
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.servers import pinned
from tests.toolkit.vendor import (
    DEV_TEAM,
    FIRST_PATCH,
    PLAY_ENV,
    REVISED_PATCH,
    SHIPPED,
)

TEAM_ASK_REPLY = "ok: gnirts a esrever"
TEAM_ECHO_REPLY = "hello"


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

    def test_directory_example_runs_without_a_broker_argument(self) -> None:
        assert example_command("team_ask/main.py") == [
            sys.executable,
            str(REPO_ROOT / "examples/team_ask/main.py"),
        ]

    def test_script_example_receives_the_pinned_broker_argument(self) -> None:
        assert example_command("request_reply.py", "--message", "hello mesh") == [
            sys.executable,
            str(REPO_ROOT / "examples/request_reply.py"),
            str(pinned().executable),
            "--message",
            "hello mesh",
        ]

    def test_team_ask_example_prints_the_reviewed_reply(
        self, managed_broker: Path
    ) -> None:
        result = run_example_result("team_ask/main.py")
        readme = (REPO_ROOT / "examples/team_ask/README.md").read_text()
        assert TEAM_ASK_REPLY in result.stdout
        assert result.stderr == ""
        assert "Team ask" in readme
        assert TEAM_ASK_REPLY in readme

    def test_team_slack_readme_names_the_dm_that_yields_the_reviewed_reply(
        self,
    ) -> None:
        readme = (REPO_ROOT / "examples/team_slack/README.md").read_text()
        assert "DM `reverse a string`" in readme
        assert f"Expect `{TEAM_ASK_REPLY}`" in readme

    def test_team_slack_readme_exports_the_slack_settings(self) -> None:
        readme = (REPO_ROOT / "examples/team_slack/README.md").read_text()
        assert "export SLACK_APP_ID=" in readme
        assert "export SLACK_WORKSPACE_ID=" in readme
        assert "export SLACK_OWNER_ID=" in readme
        assert "export SLACK_APP_TOKEN=" in readme
        assert "export SLACK_BOT_TOKEN=" in readme

    def test_team_echo_example_prints_hello(self, managed_broker: Path) -> None:
        result = run_example_result("team_echo/main.py")
        readme = (REPO_ROOT / "examples/team_echo/README.md").read_text()
        assert result.stdout == f"{TEAM_ECHO_REPLY}\n"
        assert result.stderr == ""
        assert "Team echo" in readme
        assert TEAM_ECHO_REPLY in readme

    def test_team_add_example_prints_the_reviewed_reply(
        self, managed_broker: Path
    ) -> None:
        result = run_example_result("team_add/main.py")
        readme = (REPO_ROOT / "examples/team_add/README.md").read_text()
        assert TEAM_ASK_REPLY in result.stdout
        assert result.stderr == ""
        assert "Team add" in readme
        assert TEAM_ASK_REPLY in readme

    @pytest.mark.parametrize(
        ("example", "title"),
        [
            ("team_harness/main.py", "Team harness"),
            ("team_mixed/main.py", "Team mixed"),
        ],
    )
    def test_harness_team_example_prints_the_reviewed_reply(
        self,
        managed_broker: Path,
        tmp_path: Path,
        example: str,
        title: str,
    ) -> None:
        clients = Harnesses(tmp_path)
        result = run_example_result(
            example,
            env={
                "PATH": clients.path_with(
                    **{
                        "codex": clients.binary,
                        "claude": clients.binary,
                        Cursor.command: clients.binary,
                    }
                ),
                "CODEX_API_KEY": "scripted",
                "ANTHROPIC_API_KEY": "scripted",
                "CURSOR_API_KEY": "scripted",
            },
        )
        readme = (
            REPO_ROOT / "examples" / example.replace("main.py", "README.md")
        ).read_text()
        assert TEAM_ASK_REPLY in result.stdout
        assert result.stderr == ""
        assert title in readme
        assert TEAM_ASK_REPLY in readme
        assert "peers=" in readme
        assert "OPENAI_API_KEY" in readme

    @pytest.mark.parametrize(
        "example",
        ["team_harness/main.py", "team_mixed/main.py"],
    )
    def test_harness_team_example_accepts_openai_key_when_codex_key_is_absent(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        example: str,
    ) -> None:
        monkeypatch.delenv("CODEX_API_KEY", raising=False)
        clients = Harnesses(tmp_path)
        result = run_example_result(
            example,
            env={
                "PATH": clients.path_with(
                    **{
                        "codex": clients.binary,
                        "claude": clients.binary,
                        Cursor.command: clients.binary,
                    }
                ),
                "OPENAI_API_KEY": "scripted",
                "ANTHROPIC_API_KEY": "scripted",
                "CURSOR_API_KEY": "scripted",
            },
        )
        assert TEAM_ASK_REPLY in result.stdout
        assert result.stderr == ""

    @pytest.mark.parametrize(
        "example",
        ["team_harness/main.py", "team_mixed/main.py"],
    )
    def test_harness_team_example_names_codex_key_when_no_provider_key_is_set(
        self,
        managed_broker: Path,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        example: str,
    ) -> None:
        monkeypatch.delenv("CODEX_API_KEY", raising=False)
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        clients = Harnesses(tmp_path)
        with pytest.raises(subprocess.CalledProcessError) as stopped:
            run_example_result(
                example,
                env={
                    "PATH": clients.path_with(
                        **{
                            "codex": clients.binary,
                            "claude": clients.binary,
                            Cursor.command: clients.binary,
                        }
                    ),
                    "ANTHROPIC_API_KEY": "scripted",
                    "CURSOR_API_KEY": "scripted",
                },
            )
        assert "KeyError: 'CODEX_API_KEY'" in stopped.value.stderr

    @pytest.mark.parametrize(
        ("example", "title"),
        [
            ("team_microvm/README.md", "Team MicroVM"),
            ("team_microvm_mixed/README.md", "Team MicroVM mixed"),
        ],
    )
    def test_microvm_team_example_readme_names_the_reviewed_reply(
        self, example: str, title: str
    ) -> None:
        readme = (REPO_ROOT / "examples" / example).read_text()
        skill = (REPO_ROOT / "examples/team_microvm/echo-skill/SKILL.md").read_text()
        assert title in readme
        assert TEAM_ASK_REPLY in readme
        assert "peers=" in readme
        assert "OPENAI_API_KEY" in readme
        assert (
            skill
            == (REPO_ROOT / "examples/team_harness/echo-skill/SKILL.md").read_text()
        )

    def test_harness_lead_skill_follows_the_team_prompt(self) -> None:
        skill = (REPO_ROOT / "examples/team_harness/echo-skill/SKILL.md").read_text()
        assert skill == (
            "---\n"
            "name: echo-skill\n"
            "description: Sample skill copied into the lead home.\n"
            "---\n"
            "\n"
            "This skill is installed for the lead. Follow the team prompt.\n"
        )
