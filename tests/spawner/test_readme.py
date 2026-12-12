"""Exercise the README's communication boundaries through the installed package."""

from __future__ import annotations

from pathlib import Path
from runpy import run_path

import pytest

from agentmesh.contract.errors import SendRefused
from tests.paths import REPO_ROOT


class TestReadme:
    def test_only_the_reviewer_can_forward_a_draft_to_the_publisher(
        self, tmp_path: Path
    ) -> None:
        readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
        example = tmp_path / "example.py"
        code = readme.split("```python\n", 1)[1].split("```", 1)[0]
        example.write_text(code, encoding="utf-8")
        namespace = run_path(str(example))
        writer = namespace["writer"]
        reviewer = namespace["reviewer"]
        publisher = namespace["publisher"]

        assert writer.send_subject(reviewer.name) == reviewer.subject
        assert reviewer.send_subject(publisher.name) == publisher.subject
        with pytest.raises(SendRefused):
            writer.send_subject(publisher.name)
