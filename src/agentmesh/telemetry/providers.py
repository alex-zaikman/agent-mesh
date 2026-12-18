"""Check provider ownership before starting any exporters."""

from opentelemetry import logs, metrics, trace

# Only the trace API publicly exports its startup proxy type.
_METER_PROXY_MODULE = "opentelemetry.metrics._internal"
_LOGGER_PROXY_MODULE = "opentelemetry.logs._internal"


def pending_metrics(provider: metrics.MeterProvider) -> bool:
    return type(provider).__module__ == _METER_PROXY_MODULE


def require_unconfigured() -> None:
    if (
        not isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider)
        or not pending_metrics(metrics.get_meter_provider())
        or type(logs.get_logger_provider()).__module__ != _LOGGER_PROXY_MODULE
    ):
        raise RuntimeError("OpenTelemetry providers already configured")
