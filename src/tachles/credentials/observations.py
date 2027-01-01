"""Reduce provider events to bounded, allocation-local evidence. No payload export."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from opentelemetry.trace import Span

from tachles.contract.relay import OPENAI_HOST
from tachles.telemetry import names
from tachles.telemetry.usage import (
    DIRECTIONS,
    MEASUREMENT_LIMIT,
    TokenUsage,
    report,
    tokens,
)

# Independent of forwarding limits. Stop observing instead of evicting dedup keys.
MAX_MESSAGE = 1 << 20
MAX_BYTES = 16 << 20
MAX_RECORDS = 8192
MAX_STREAMS = 4
MAX_RESPONSES = 64
MAX_TOOLS = 256
MAX_ID = 256
CALLS = frozenset(
    {
        "function_call",
        "custom_tool_call",
        "local_shell_call",
        "tool_search_call",
        "web_search_call",
        "image_generation_call",
        "tool_use",
        "server_tool_use",
    }
)


def identifier(value: object) -> str:
    if not isinstance(value, str) or not value or len(value.encode()) > MAX_ID:
        raise ValueError("unusable provider identifier")
    return value


@dataclass
class Response:
    provider: str
    transport: str
    usage: TokenUsage | None = None
    writes: int | None = None
    calls: Counter[str] = field(default_factory=Counter)
    aliases: dict[str, str] = field(default_factory=dict, repr=False)
    partial: bool = False

    def finish(self, raw: dict[str, Any]) -> None:
        values = tokens(raw)
        cached = raw.get("input_tokens_details", {}).get("cached_tokens")
        if cached is not None:
            values.update(tokens({"cached_input_tokens": cached}))
        writes = raw.get("cache_creation_input_tokens")
        if writes is not None and (
            type(writes) is not int or not 0 <= writes < MEASUREMENT_LIMIT
        ):
            self.partial = True
            writes = None
        if self.usage is not None:
            self.partial |= (self.usage, self.writes) != (values, writes)
            return
        self.usage, self.writes = values, writes
        self.partial |= (
            "input_tokens" not in values
            or "output_tokens" not in values
            or (
                "cached_input_tokens" not in values
                and (cached is not None or "cache_read_input_tokens" in raw)
            )
        )

    def attributes(self, ordinal: int) -> dict[str, str | int | bool]:
        fields: dict[str, str | int | bool] = {
            names.PROVIDER: self.provider,
            names.TRANSPORT: self.transport,
            names.ORDINAL: ordinal,
            names.PARTIAL: self.partial or self.usage is None,
        }
        if self.calls or not fields[names.PARTIAL]:
            fields[names.TOOLS] = self.calls.total()
        for kind, count in self.calls.items():
            fields[f"{names.TOOLS}.{kind}"] = count
        if self.writes is not None:
            fields[names.CACHE_WRITE] = self.writes
        for key, _, attribute in DIRECTIONS:
            value = (self.usage or {}).get(key)
            if isinstance(value, int):
                fields[attribute] = value
        return fields


@dataclass
class Observations:
    contacts: dict[str, dict[str, bool | int]] = field(default_factory=dict)
    responses: dict[tuple[str, str], Response] = field(default_factory=dict, repr=False)
    partial: bool = False
    remaining: int = MAX_BYTES
    records: int = MAX_RECORDS
    streams: int = 0
    tools: int = 0

    def response(self, host: str, identity: object, transport: str) -> Response:
        key = host, identifier(identity)
        if key not in self.responses:
            if len(self.responses) >= MAX_RESPONSES:
                raise ValueError("response limit")
            self.responses[key] = Response(host, transport)
        return self.responses[key]

    def tool(self, response: Response, item: dict[str, Any]) -> None:
        kind = item["type"]
        if kind not in CALLS:
            if kind not in {
                "text",
                "thinking",
                "redacted_thinking",
                "message",
                "reasoning",
                "compaction",
                "refusal",
            } and not kind.endswith(("_output", "_result")):
                response.partial = True
            return
        ids = {
            identifier(item[k]) for k in ("call_id", "id") if item.get(k) is not None
        }
        if not ids:
            response.partial = True
            return
        known = ids.intersection(response.aliases)
        if any(response.aliases[i] != kind for i in known):
            response.partial = True
            return
        self.tools += len(ids - known)
        if self.tools > MAX_TOOLS:
            raise ValueError("tool id limit")
        if not known:
            response.calls[kind] += 1
        response.aliases.update(dict.fromkeys(ids, kind))

    def export(self, span: Span, agent: str) -> None:
        for host, flags in self.contacts.items():
            span.add_event(names.CONTACT, {names.PROVIDER: host, **flags})
        totals: Counter[str] = Counter()
        missing = set()
        for ordinal, response in enumerate(self.responses.values(), 1):
            span.add_event(names.RESPONSE, response.attributes(ordinal))
            usage = response.usage or {}
            for key, _, _ in DIRECTIONS:
                value = usage.get(key)
                if isinstance(value, int):
                    totals[key] += value
                else:
                    missing.add(key)
            self.partial |= response.partial or response.usage is None
        if self.partial or any(n >= MEASUREMENT_LIMIT for n in totals.values()):
            span.set_attribute(names.PARTIAL, True)
            missing.update(totals)
        report(span, agent, tokens(dict(totals)), missing)


@dataclass
class Events:
    """One response sequence at a time per HTTP exchange or server socket."""

    owner: Observations
    host: str
    transport: str
    active: Response | None = None
    cumulative: dict[str, Any] = field(default_factory=dict, repr=False)
    seen: bool = False

    def start(self, payload: dict[str, Any]) -> Response:
        self.seen = True
        self.active = self.owner.response(self.host, payload["id"], self.transport)
        return self.active

    def current(self) -> Response:
        if self.active is None:
            raise ValueError("uncorrelated provider event")
        return self.active

    def accept(self, event: dict[str, Any]) -> None:
        if self.transport == "json":
            self.complete(event)
            return
        kind = event["type"]
        if self.host == OPENAI_HOST:
            if kind == "response.created":
                self.start(event["response"])
            elif kind == "response.output_item.done":
                self.owner.tool(self.current(), event["item"])
            elif kind in {"response.completed", "response.incomplete"}:
                self.complete(event["response"])
            elif kind in {"response.failed", "error"}:
                self.owner.partial = True
        elif kind == "message_start":
            message = event["message"]
            self.start(message)
            self.cumulative = usage_fields(message.get("usage", {}))
        elif kind == "content_block_start":
            self.owner.tool(self.current(), event["content_block"])
        elif kind == "message_delta":
            self.cumulative.update(usage_fields(event.get("usage", {})))
        elif kind == "message_stop" and self.active is not None:
            self.active.finish(self.cumulative)
            self.active = None
        elif kind == "error":
            self.owner.partial = True

    def complete(self, payload: dict[str, Any]) -> None:
        response = self.start(payload)
        for item in payload.get(
            "output" if self.host == OPENAI_HOST else "content", []
        ):
            self.owner.tool(response, item)
        response.finish(payload.get("usage") or {})
        self.active = None


def usage_fields(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        key: value
        for key, value in raw.items()
        if key
        in {
            "input_tokens",
            "output_tokens",
            "cache_read_input_tokens",
            "cache_creation_input_tokens",
        }
        and type(value) is int
    }
