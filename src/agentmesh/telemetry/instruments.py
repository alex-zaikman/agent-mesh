"""Cache mesh metric instruments for the active provider."""

from __future__ import annotations

from functools import cache

from opentelemetry import metrics

from agentmesh.telemetry import names

# The API returns a deferred proxy before the host installs a provider.
_PROXY_MODULE = "opentelemetry.metrics._internal"


def has_meter_provider() -> bool:
    provider = metrics.get_meter_provider()
    return (
        not isinstance(provider, metrics.NoOpMeterProvider)
        and type(provider).__module__ != _PROXY_MODULE
    )


@cache
def counter(name: str) -> metrics.Counter:
    return metrics.get_meter(names.SCOPE).create_counter(name)


@cache
def active(name: str) -> metrics.UpDownCounter:
    return metrics.get_meter(names.SCOPE).create_up_down_counter(name)


@cache
def duration(name: str) -> metrics.Histogram:
    return metrics.get_meter(names.SCOPE).create_histogram(name, unit=names.SECONDS)
