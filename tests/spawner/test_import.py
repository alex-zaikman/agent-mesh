"""Base import stays free of the optional Slack extra."""

from __future__ import annotations

import subprocess
import sys


class TestImport:
    def test_import_agentmesh_leaves_slack_sdk_unloaded(self) -> None:
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                "import agentmesh, sys; assert 'slack_sdk' not in sys.modules",
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0
        assert result.stderr == ""
