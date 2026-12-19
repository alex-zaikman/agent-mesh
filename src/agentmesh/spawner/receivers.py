"""Separate untrusted CLI receivers from the host's OTLP/HTTP destinations."""

from __future__ import annotations

import os
from http.client import HTTP_PORT, HTTPS_PORT
from ipaddress import ip_address
from typing import Protocol, runtime_checkable
from urllib.parse import SplitResult, urlsplit

from opentelemetry import trace

# Match the OTLP/HTTP exporters without requiring the optional SDK at launch.
_DEFAULT_ENDPOINT = "http://localhost:4318"
type Receiver = tuple[str, int]


def _hostname(host: str) -> str:
    """Normalize literal addresses offline. DNS aliases remain operator-owned."""
    try:
        address = ip_address(host)
    except ValueError:
        return host
    return "localhost" if address.is_loopback else str(address)


def _receiver(url: SplitResult) -> Receiver:
    port = url.port
    if port is None:
        port = HTTPS_PORT if url.scheme == "https" else HTTP_PORT
    return _hostname((url.hostname or "").rstrip(".")), port


def host_receivers() -> frozenset[Receiver]:
    base = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT") or _DEFAULT_ENDPOINT
    return frozenset(
        _receiver(urlsplit(os.getenv(f"OTEL_EXPORTER_OTLP_{signal}_ENDPOINT") or base))
        for signal in ("TRACES", "METRICS", "LOGS")
    )


@runtime_checkable
class ReceiverHost(Protocol):
    @property
    def mesh_receivers(self) -> frozenset[Receiver]: ...


def require_separate_receiver(url: SplitResult) -> None:
    host = trace.get_tracer_provider()
    receivers = (
        host.mesh_receivers if isinstance(host, ReceiverHost) else host_receivers()
    )
    if _receiver(url) in receivers:
        raise ValueError("use a separate agent telemetry endpoint")
