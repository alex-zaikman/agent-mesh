"""Run the shipped example through its command-line entry point."""

import subprocess
import sys
from pathlib import Path

from tests.toolkit.servers import pinned


class TestExamples:
    def test_request_reply_prints_the_workers_response(self) -> None:
        script = Path(__file__).parents[2] / "examples" / "request_reply.py"
        result = subprocess.run(
            [
                sys.executable,
                str(script),
                str(pinned().executable),
                "--message",
                "hello mesh",
            ],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        assert result.stdout == "HELLO MESH\n"
