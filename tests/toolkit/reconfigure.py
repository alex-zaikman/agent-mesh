"""Exercise a real mesh after an attempt to replace its OTLP destination."""

import logging
import os
import sys

import pytest
from opentelemetry import logs, metrics, trace

from agentmesh.logs.configure import configure
from agentmesh.settings.logs import LogFormat, LogSettings
from agentmesh.spawner.telemetry import configure_telemetry
from tests.toolkit.otelhost import send_and_replay


def providers() -> tuple[
    logs.LoggerProvider, metrics.MeterProvider, trace.TracerProvider
]:
    return (
        logs.get_logger_provider(),
        metrics.get_meter_provider(),
        trace.get_tracer_provider(),
    )


def exercise(owner: str) -> None:
    match owner:
        case "retry":
            os.environ["OTEL_BLRP_MAX_QUEUE_SIZE"] = "256"
            with pytest.raises(ValueError, match="max_export_batch_size"):
                configure_telemetry(service_name="invalid")
            del os.environ["OTEL_BLRP_MAX_QUEUE_SIZE"]
            configure_telemetry(service_name="corrected")
        case "lifecycle":
            configure(LogSettings(level=logging.INFO, format=LogFormat.JSON))
            configure_telemetry(service_name="lifecycle")
        case "logs":
            logs.set_logger_provider(logs.NoOpLoggerProvider())
        case "metrics":
            metrics.set_meter_provider(metrics.NoOpMeterProvider())
        case "traces":
            trace.set_tracer_provider(trace.NoOpTracerProvider())
        case endpoint:
            configure_telemetry(service_name="original")
            os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"] = endpoint
    original = providers()
    with pytest.raises(RuntimeError):
        configure_telemetry(service_name="replacement")
    if any(
        before is not after for before, after in zip(original, providers(), strict=True)
    ):
        raise RuntimeError("reconfiguration replaced an application provider")
    identity, *_ = send_and_replay()
    print(identity)


if __name__ == "__main__":
    exercise(sys.argv[1])
