"""`configure` applies the level and formatter to the root logger."""

from __future__ import annotations

import json
import logging
import re
from unittest import mock

import pytest

from agentmesh.logs.settings import LogFormat, LogLevel, LogSettings, configure

PROBE = "agentmesh.logs.probe"
pytestmark = pytest.mark.usefixtures("restored_root_logger")


def _messages(err: str) -> list[str]:
    return [line.rsplit(" ", 1)[-1] for line in err.splitlines()]


class TestConfigure:
    def test_unset_environment_writes_one_json_warning(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        configure()
        log = logging.getLogger(PROBE)
        log.info("quiet")
        log.warning("kept")

        raw = capsys.readouterr().err
        found = json.loads(raw)
        assert found == {
            "time": mock.ANY,
            "level": "WARNING",
            "logger": PROBE,
            "message": "kept",
        }
        assert raw.splitlines() == [json.dumps(found, ensure_ascii=False)]

    def test_json_formatter_writes_one_object(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        configure(
            LogSettings(
                agentmesh_log_level=LogLevel.INFO, agentmesh_log_format=LogFormat.JSON
            )
        )
        logging.getLogger(PROBE).info("café")

        raw = capsys.readouterr().err
        found = json.loads(raw)
        assert found == {
            "time": mock.ANY,
            "level": "INFO",
            "logger": PROBE,
            "message": "café",
        }
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}", found["time"])
        assert raw.splitlines() == [json.dumps(found, ensure_ascii=False)]

    def test_text_formatter_writes_one_plain_line(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        configure(
            LogSettings(
                agentmesh_log_level=LogLevel.INFO, agentmesh_log_format=LogFormat.TEXT
            )
        )
        logging.getLogger(PROBE).info("hello")

        head, message = capsys.readouterr().err.strip().rsplit(": ", 1)
        stamp, level, name = head.rsplit(" ", 2)
        assert (level, name, message) == ("INFO", PROBE, "hello")
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}", stamp)

    @pytest.mark.parametrize(
        ("level", "calls", "kept"),
        [
            (
                LogLevel.WARNING,
                ((logging.INFO, "quiet"), (logging.WARNING, "kept")),
                ["kept"],
            ),
            (LogLevel.DEBUG, ((logging.DEBUG, "kept"),), ["kept"]),
            (
                LogLevel.ERROR,
                ((logging.WARNING, "quiet"), (logging.ERROR, "kept")),
                ["kept"],
            ),
        ],
    )
    def test_only_records_at_or_above_the_level_are_written(
        self,
        capsys: pytest.CaptureFixture[str],
        level: LogLevel,
        calls: tuple[tuple[int, str], ...],
        kept: list[str],
    ) -> None:
        configure(
            LogSettings(agentmesh_log_level=level, agentmesh_log_format=LogFormat.TEXT)
        )
        log = logging.getLogger(PROBE)
        for message_level, message in calls:
            log.log(message_level, message)

        assert _messages(capsys.readouterr().err) == kept

    def test_logger_created_before_configuration_still_emits(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        log = logging.getLogger(PROBE)
        configure(
            LogSettings(
                agentmesh_log_level=LogLevel.INFO, agentmesh_log_format=LogFormat.TEXT
            )
        )
        log.info("kept")

        assert _messages(capsys.readouterr().err) == ["kept"]

    def test_configuring_again_does_not_duplicate_a_record(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        settings = LogSettings(
            agentmesh_log_level=LogLevel.INFO, agentmesh_log_format=LogFormat.TEXT
        )
        configure(settings)
        configure(settings)
        logging.getLogger(PROBE).info("once")

        assert _messages(capsys.readouterr().err) == ["once"]

    @pytest.mark.parametrize(
        "log_environment",
        [(LogLevel.ERROR.value, LogFormat.TEXT.value)],
        indirect=True,
    )
    @pytest.mark.usefixtures("log_environment")
    def test_omitted_settings_come_from_the_environment(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        configure()
        log = logging.getLogger(PROBE)
        log.warning("quiet")
        log.error("kept")

        assert _messages(capsys.readouterr().err) == ["kept"]
