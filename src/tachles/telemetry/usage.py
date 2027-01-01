"""Validate token measurements once for native and guest turns."""

from typing import TypedDict

from opentelemetry.trace import Span

from tachles.telemetry import instruments, names

# OTLP integer measurements are signed 64-bit values.
MEASUREMENT_LIMIT = 1 << 63


class TokenUsage(TypedDict, total=False):
    input_tokens: int
    output_tokens: int
    cached_input_tokens: int


def tokens(raw: object) -> TokenUsage:
    usage: TokenUsage = {}
    if not isinstance(raw, dict):
        return usage
    for key in ("input_tokens", "output_tokens", "cached_input_tokens"):
        value = raw.get(key)
        if key == "cached_input_tokens" and value is None:
            value = raw.get("cache_read_input_tokens")
        if type(value) is int and 0 <= value < MEASUREMENT_LIMIT:
            usage[key] = value
    return usage


DIRECTIONS = (
    ("input_tokens", "input", names.INPUT),
    ("output_tokens", "output", names.OUTPUT),
    ("cached_input_tokens", "cached", names.CACHED),
)


def report(
    span: Span, agent: str, usage: TokenUsage, incomplete: set[str] | None = None
) -> None:
    for key, direction, attribute in DIRECTIONS:
        value = usage.get(key)
        if isinstance(value, int) and value < MEASUREMENT_LIMIT:
            if not incomplete or key not in incomplete:
                span.set_attribute(attribute, value)
            instruments.counter(names.TOKENS).add(
                value, {names.AGENT: agent, names.DIRECTION: direction}
            )
