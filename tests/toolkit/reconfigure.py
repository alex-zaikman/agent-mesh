"""Exercise a real mesh after an attempt to replace its OTLP destination."""

import os
import sys

import pytest
from opentelemetry import logs, metrics, trace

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
