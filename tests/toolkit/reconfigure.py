"""Attempt to replace the active OTLP destination in an isolated host."""

import logging
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from opentelemetry import logs, metrics, trace

from agentmesh.database.connection import open_engine
from agentmesh.logs.events import ExportEvent
from agentmesh.spawner.telemetry import configure_telemetry
from agentmesh.telemetry import context, instruments, names


def exercise(owner: str) -> None:
    match owner:
        case "logs":
            logs.set_logger_provider(logs.NoOpLoggerProvider())
        case "metrics":
            metrics.set_meter_provider(metrics.NoOpMeterProvider())
        case "traces":
            trace.set_tracer_provider(trace.NoOpTracerProvider())
        case endpoint:
            configure_telemetry(service_name="original")
            os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = endpoint
    try:
        configure_telemetry(service_name="replacement")
    except RuntimeError:
        print("rejected")
    with (
        TemporaryDirectory() as directory,
        context.operation(names.TASK_START),
        open_engine(f"sqlite:///{Path(directory) / 'store.db'}") as engine,
        engine.connect() as connection,
    ):
        connection.exec_driver_sql("SELECT 1")
        logging.getLogger(names.SCOPE).info(ExportEvent.TASK_SUMMARY)
        instruments.counter(names.SENT).add(1)


if __name__ == "__main__":
    exercise(sys.argv[1])
