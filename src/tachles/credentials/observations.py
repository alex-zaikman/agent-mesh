"""Reduce provider events to bounded, allocation-local evidence. No payload export."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from opentelemetry.trace import Span

from tachles.contract.relay import OPENAI_HOST
from tachles.telemetry import names
from tachles.telemetry.usage import (
    CACHE_READ,
    CACHED_INPUT,
    DIRECTIONS,
    MEASUREMENT_LIMIT,
    TokenUsage,
    measurement,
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
CACHE_CREATION = "cache_creation_input_tokens"
JSON = "json"
SSE = "sse"
WEBSOCKET = "websocket"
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
    aliases: dict[str, tuple[str, int]] = field(default_factory=dict, repr=False)
    partial: bool = False

    def finish(self, raw: dict[str, Any]) -> None:
        values = tokens(raw)
        details = raw.get("input_tokens_details", {})
        if not isinstance(details, dict):
            self.partial = True
            details = {}
        cached = details.get("cached_tokens")
        if cached is not None:
            values.update(tokens({CACHED_INPUT: cached}))
        writes = raw.get(CACHE_CREATION)
        if CACHE_CREATION in raw and not measurement(writes):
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
                CACHED_INPUT not in values and (cached is not None or CACHE_READ in raw)
            )
        )

    @property
    def incomplete(self) -> bool:
        return self.partial or self.usage is None

    def attributes(self, ordinal: int) -> dict[str, str | int | bool]:
        fields: dict[str, str | int | bool] = {
            names.PROVIDER: self.provider,
            names.TRANSPORT: self.transport,
            names.ORDINAL: ordinal,
            names.PARTIAL: self.incomplete,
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

    def gap(self, host: str) -> None:
        self.partial = True
        self.contacts.setdefault(host, {})[names.PARTIAL] = True

    def response(self, host: str, identity: object, transport: str) -> Response:
        key = host, identifier(identity)
        if key not in self.responses:
            if len(self.responses) >= MAX_RESPONSES:
                raise ValueError("response limit")
            self.responses[key] = Response(host, transport)
        return self.responses[key]

    def tool(self, response: Response, item: dict[str, Any]) -> int | None:
        if not isinstance(item, dict) or not isinstance(kind := item.get("type"), str):
            response.partial = True
            return None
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
            return None
        try:
            ids = {
                identifier(item[k])
                for k in ("call_id", "id")
                if item.get(k) is not None
            }
        except ValueError:
            response.partial = True
            return None
        known = {response.aliases[i] for i in ids if i in response.aliases}
        if not ids or len(known) > 1:
            response.partial = True
            return None
        new_call = not known
        if known:
            previous, ordinal = known.pop()
            if previous != kind:
                response.partial = True
                return None
        elif response.usage is not None:
            response.partial = True
            return None
        else:
            ordinal = response.calls.total() + 1
        if response.usage is None:
            added = len(ids - response.aliases.keys())
            if self.tools + added > MAX_TOOLS:
                response.partial = True
                self.gap(response.provider)
                return None
            self.tools += added
            if new_call:
                response.calls[kind] += 1
            response.aliases.update(dict.fromkeys(ids, (kind, ordinal)))
        return ordinal

    def export(self, span: Span, agent: str) -> None:
        lost_stream = self.partial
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
            if response.incomplete:
                self.gap(response.provider)
        for host, flags in self.contacts.items():
            span.add_event(names.CONTACT, {names.PROVIDER: host, **flags})
        if self.partial or any(n >= MEASUREMENT_LIMIT for n in totals.values()):
            span.set_attribute(names.PARTIAL, True)
        if lost_stream:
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
        if self.transport == JSON:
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
                self.reject()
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
            self.reject()

    def reject(self) -> None:
        self.owner.contacts[self.host][names.REJECTED] = True
        self.owner.gap(self.host)
        self.active = None

    def complete(self, payload: dict[str, Any]) -> None:
        self.owner.contacts[self.host][names.SUCCESS] = True
        response = self.start(payload)
        items = payload.get("output" if self.host == OPENAI_HOST else "content")
        if isinstance(items, list):
            observed = {self.owner.tool(response, item) for item in items}
            observed.discard(None)
            response.partial |= len(observed) != response.calls.total()
        else:
            response.partial = True
        response.finish(payload.get("usage") or {})
        self.active = None


def usage_fields(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        key: value if measurement(value) else None
        for key, value in raw.items()
        if key
        in {
            "input_tokens",
            "output_tokens",
            CACHE_READ,
            CACHE_CREATION,
        }
    }
