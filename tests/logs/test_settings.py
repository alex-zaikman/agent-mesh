"""The log level and formatter are read from the environment."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from agentmesh.logs.settings import LogFormat, LogLevel, LogSettings
from tests.toolkit.checks import failure_types


class TestLogSettings:
    @pytest.mark.parametrize(
        ("log_environment", "level", "style"),
        [
            pytest.param((None, None), LogLevel.WARNING, LogFormat.JSON, id="unset"),
            pytest.param(("", ""), LogLevel.WARNING, LogFormat.JSON, id="empty"),
            *[
                pytest.param(
                    (level.value, None), level, LogFormat.JSON, id=f"level-{level}"
                )
                for level in LogLevel
            ],
            *[
                pytest.param((None, style.value), LogLevel.WARNING, style, id=style)
                for style in LogFormat
            ],
        ],
        indirect=["log_environment"],
    )
    @pytest.mark.usefixtures("log_environment")
    def test_level_and_format_are_read_from_the_environment(
        self, level: LogLevel, style: LogFormat
    ) -> None:
        settings = LogSettings()

        assert (settings.agentmesh_log_level, settings.agentmesh_log_format) == (
            level,
            style,
        )

    @pytest.mark.parametrize(
        "log_environment",
        [("info", None), ("NOPE", None), (None, "JSON"), (None, "yaml")],
        indirect=True,
    )
    @pytest.mark.usefixtures("log_environment")
    def test_other_value_fails_loading(self) -> None:
        with pytest.raises(ValidationError):
            LogSettings()

    @pytest.mark.usefixtures("log_environment")
    def test_loaded_settings_cannot_be_assigned(self) -> None:
        settings = LogSettings()

        with pytest.raises(ValidationError) as caught:
            settings.agentmesh_log_level = LogLevel.DEBUG

        assert failure_types(caught.value) == ["frozen_instance"]
