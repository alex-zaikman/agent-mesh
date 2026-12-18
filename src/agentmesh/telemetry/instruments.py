"""Use the installed meter's instrument registry."""

from opentelemetry import metrics

from agentmesh.telemetry import names
from agentmesh.telemetry.providers import pending_metrics


def installed_meter() -> metrics.Meter | None:
    provider = metrics.get_meter_provider()
    if pending_metrics(provider) or isinstance(provider, metrics.NoOpMeterProvider):
        return None
    return provider.get_meter(names.SCOPE)


def _meter() -> metrics.Meter:
    # Creating proxy instruments per event would retain them until SDK setup.
    return installed_meter() or metrics.NoOpMeter(names.SCOPE)


def counter(name: str) -> metrics.Counter:
    return _meter().create_counter(name)


def active(name: str) -> metrics.UpDownCounter:
    return _meter().create_up_down_counter(name)


def duration(name: str) -> metrics.Histogram:
    return _meter().create_histogram(name, unit=names.SECONDS)
