"""Validate token measurements once for native and guest turns."""

from typing import TypedDict, TypeGuard

from opentelemetry.trace import Span

from tachles.telemetry import instruments, names

# OTLP integer measurements are signed 64-bit values.
MEASUREMENT_LIMIT = 1 << 63
INPUT_TOKENS = "input_tokens"
OUTPUT_TOKENS = "output_tokens"
CACHED_INPUT = "cached_input_tokens"
CACHE_READ = "cache_read_input_tokens"


class TokenUsage(TypedDict, total=False):
    input_tokens: int
    output_tokens: int
    cached_input_tokens: int


def measurement(value: object) -> TypeGuard[int]:
    return type(value) is int and 0 <= value < MEASUREMENT_LIMIT


def tokens(raw: object) -> TokenUsage:
    usage: TokenUsage = {}
    if not isinstance(raw, dict):
        return usage
    for key, _, _ in DIRECTIONS:
        value = raw.get(key)
        if key == CACHED_INPUT and value is None:
            value = raw.get(CACHE_READ)
        if measurement(value):
            usage[key] = value
    return usage


DIRECTIONS = (
    (INPUT_TOKENS, "input", names.INPUT),
    (OUTPUT_TOKENS, "output", names.OUTPUT),
    (CACHED_INPUT, "cached", names.CACHED),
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
