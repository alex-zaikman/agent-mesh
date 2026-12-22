"""Guest skill copy keeps the skill when HOME and the workspace are the same directory."""

from __future__ import annotations

from pathlib import Path

import pytest

from agentmesh.runtimes.harness.claude import ClaudeCode
from agentmesh.runtimes.harness.codex import Codex
from agentmesh.spawner.declare import SKILL_FILE
from agentmesh.spawner.harness import install_skills

SKILL_NAME = "echo-skill"


class TestGuestSkills:
    @pytest.mark.parametrize(
        ("provider", "relative"),
        [
            (Codex(), Path(".agents") / "skills"),
            (ClaudeCode(), Path(".claude") / "skills"),
        ],
    )
    def test_home_equal_to_workspace_keeps_the_copied_skill(
        self, provider: Codex | ClaudeCode, relative: Path, tmp_path: Path
    ) -> None:
        skill = tmp_path / SKILL_NAME
        skill.mkdir()
        (skill / SKILL_FILE).write_text(SKILL_NAME)
        staging = tmp_path / "staging"
        staging.mkdir()
        install_skills(provider, staging, staging, (skill,))
        copied = staging / relative / SKILL_NAME / SKILL_FILE
        assert copied.read_text() == SKILL_NAME
