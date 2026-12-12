"""`configure` applies the level and formatter to the root logger."""

from __future__ import annotations

import json
import logging
from contextlib import closing
from datetime import datetime
from io import StringIO
from logging.handlers import QueueHandler, QueueListener
from queue import Queue
from unittest import mock
from uuid import UUID

import pytest

from agentmesh.logs.configure import TIME_FORMAT, configure
from agentmesh.logs.context import ContextFilter, correlation, log_identity
from agentmesh.settings.logs import LogFormat, LogSettings

PROBE = "agentmesh.logs.probe"
CORRELATION_ID = UUID(int=1)
MESSAGE_ID = UUID(int=2)
MESH_ID = UUID(int=3)
LAUNCH_ID = UUID(int=4)
OPERATION_ID = UUID(int=5)
AGENT_NAME = "worker"
pytestmark = pytest.mark.usefixtures("restored_root_logger")


def _messages(err: str) -> list[str]:
    return [line.rsplit(" ", 1)[-1] for line in err.splitlines()]


def _matches_time_format(stamp: str) -> None:
    assert datetime.strptime(stamp, TIME_FORMAT).strftime(TIME_FORMAT) == stamp


def _emit_scoped_and_unscoped_logs(log_format: LogFormat) -> None:
    configure(LogSettings(level=logging.INFO, format=log_format))
    log = logging.getLogger(PROBE)
    with (
        correlation(CORRELATION_ID, message_id=MESSAGE_ID),
        log_identity(
            mesh_id=str(MESH_ID), launch_id=str(LAUNCH_ID), agent_name=AGENT_NAME
        ),
    ):
        log.info("scoped", extra={"operation_id": str(OPERATION_ID)})
    log.info("unscoped")


class TestConfigure:
    def test_unset_environment_writes_one_json_warning(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        configure()
        log = logging.getLogger(PROBE)
        log.info("quiet")
        log.warning("café")

        line = capsys.readouterr().err.strip()
        found = json.loads(line)
        assert found == {
            "time": mock.ANY,
            "level": logging.getLevelName(logging.WARNING),
            "logger": PROBE,
            "message": "café",
        }
        assert "café" in line
        _matches_time_format(found["time"])

    def test_text_formatter_writes_one_plain_line(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        configure(LogSettings(level=logging.INFO, format=LogFormat.TEXT))
        logging.getLogger(PROBE).info("hello")

        head, message = capsys.readouterr().err.strip().rsplit(": ", 1)
        stamp, level, name = head.rsplit(" ", 2)
        assert (level, name, message) == (
            logging.getLevelName(logging.INFO),
            PROBE,
            "hello",
        )
        _matches_time_format(stamp)

    def test_text_output_enriches_only_the_scoped_record(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _emit_scoped_and_unscoped_logs(LogFormat.TEXT)

        scoped = (
            f"INFO {PROBE}: scoped correlation_id={CORRELATION_ID} "
            f"message_id={MESSAGE_ID} operation_id={OPERATION_ID} mesh_id={MESH_ID} "
            f"launch_id={LAUNCH_ID} agent_name={AGENT_NAME}"
        )
        assert [
            line.split(" ", 1) for line in capsys.readouterr().err.splitlines()
        ] == [
            [mock.ANY, scoped],
            [mock.ANY, f"INFO {PROBE}: unscoped"],
        ]

    def test_json_output_enriches_only_the_scoped_record(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _emit_scoped_and_unscoped_logs(LogFormat.JSON)

        assert [json.loads(line) for line in capsys.readouterr().err.splitlines()] == [
            {
                "time": mock.ANY,
                "level": "INFO",
                "logger": PROBE,
                "message": "scoped",
                "correlation_id": str(CORRELATION_ID),
                "message_id": str(MESSAGE_ID),
                "operation_id": str(OPERATION_ID),
                "mesh_id": str(MESH_ID),
                "launch_id": str(LAUNCH_ID),
                "agent_name": AGENT_NAME,
            },
            {"time": mock.ANY, "level": "INFO", "logger": PROBE, "message": "unscoped"},
        ]

    def test_logger_created_before_configuration_still_emits(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        log = logging.getLogger(PROBE)
        configure(LogSettings(level=logging.INFO, format=LogFormat.TEXT))
        log.info("kept")

        assert _messages(capsys.readouterr().err) == ["kept"]

    def test_configuring_again_does_not_duplicate_a_record(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        settings = LogSettings(level=logging.INFO, format=LogFormat.TEXT)
        configure(settings)
        configure(settings)
        logging.getLogger(PROBE).info("once")

        assert _messages(capsys.readouterr().err) == ["once"]

    @pytest.mark.parametrize(
        "log_environment",
        [(logging.getLevelName(logging.ERROR), LogFormat.TEXT.value)],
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

    def test_custom_queued_formatter_captures_context_without_affecting_siblings(
        self,
    ) -> None:
        records: Queue[logging.LogRecord] = Queue()
        custom_output = StringIO()
        sibling_output = StringIO()
        format_ = logging.Formatter(
            "%(correlation_id)s %(message)s", defaults={"correlation_id": "-"}
        )
        with (
            closing(QueueHandler(records)) as producer,
            closing(logging.StreamHandler(custom_output)) as consumer,
            closing(logging.StreamHandler(sibling_output)) as sibling,
        ):
            log = logging.getLogger(f"{PROBE}.queue")
            producer.addFilter(ContextFilter())
            consumer.setFormatter(format_)
            sibling.setFormatter(format_)
            log.addHandler(producer)
            log.addHandler(sibling)
            try:
                with correlation(CORRELATION_ID):
                    log.warning("scoped")
                    log.warning("explicit", extra={"correlation_id": "caller-value"})
                log.warning("lifecycle", extra={"correlation_id": "operation-value"})
                log.warning("unscoped")
                # Format on the listener thread after the producer's scope has exited.
                with QueueListener(records, consumer):
                    pass
            finally:
                log.removeHandler(producer)
                log.removeHandler(sibling)

        assert custom_output.getvalue().splitlines() == [
            f"{CORRELATION_ID} scoped",
            f"{CORRELATION_ID} explicit",
            "operation-value lifecycle",
            "- unscoped",
        ]
        assert sibling_output.getvalue().splitlines() == [
            "- scoped",
            "caller-value explicit",
            "operation-value lifecycle",
            "- unscoped",
        ]
