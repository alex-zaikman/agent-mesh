"""A log level or format outside its vocabulary fails to load."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from agentmesh.settings.logs import LogSettings


class TestLogSettings:
    @pytest.mark.parametrize(
        "log_environment",
        [("info", None), (None, "JSON")],
        indirect=True,
    )
    @pytest.mark.usefixtures("log_environment")
    def test_other_value_fails_loading(self) -> None:
        with pytest.raises(ValidationError):
            LogSettings()
