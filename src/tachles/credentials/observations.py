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
    INPUT_TOKENS,
    MEASUREMENT_LIMIT,
    OUTPUT_TOKENS,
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


def fields(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def identifier(value: object) -> str:
    if not isinstance(value, str) or not value or len(value.encode()) > MAX_ID:
        raise ValueError("unusable provider identifier")
    return value


@dataclass
class Response:
    provider: str
    transport: str
    usage: TokenUsage | None = None
    disputed: set[str] = field(default_factory=set)
    writes: int | None = None
    calls: Counter[str] = field(default_factory=Counter)
    aliases: dict[str, tuple[str, int]] = field(default_factory=dict, repr=False)
    usage_gap: bool = False
    tool_gap: bool = False

    def finish(self, raw: dict[str, Any]) -> None:
        values = tokens(raw)
        details = raw.get("input_tokens_details", {})
        if not isinstance(details, dict):
            self.usage_gap = True
            details = {}
        cached = details.get("cached_tokens")
        if cached is not None:
            values.update(tokens({CACHED_INPUT: cached}))
        writes = raw.get(CACHE_CREATION)
        if CACHE_CREATION in raw and not measurement(writes):
            self.usage_gap = True
            writes = None
        if self.usage is not None:
            for key, _, _ in DIRECTIONS:
                if self.usage.get(key) != values.get(key):
                    self.disputed.add(key)
            self.usage_gap |= bool(self.disputed) or self.writes != writes
            return
        self.usage, self.writes = values, writes
        self.usage_gap |= (
            INPUT_TOKENS not in values
            or OUTPUT_TOKENS not in values
            or (
                CACHED_INPUT not in values and (cached is not None or CACHE_READ in raw)
            )
        )

    @property
    def tools_complete(self) -> bool:
        return self.usage is not None and not self.tool_gap

    @property
    def partial(self) -> bool:
        return self.usage_gap or not self.tools_complete

    def attributes(self, ordinal: int) -> dict[str, str | int | bool]:
        fields: dict[str, str | int | bool] = {
            names.PROVIDER: self.provider,
            names.TRANSPORT: self.transport,
            names.ORDINAL: ordinal,
            names.PARTIAL: self.partial,
        }
        if self.calls or self.tools_complete:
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

    def response(self, host: str, identity: object, transport: str) -> Response | None:
        try:
            key = host, identifier(identity)
        except ValueError:
            self.gap(host)
            return None
        if key not in self.responses:
            if len(self.responses) >= MAX_RESPONSES:
                raise ValueError("response limit")
            self.responses[key] = Response(host, transport)
        return self.responses[key]

    def tool(self, response: Response, item: dict[str, Any]) -> int | None:
        if not isinstance(item, dict) or not isinstance(kind := item.get("type"), str):
            response.tool_gap = True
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
                response.tool_gap = True
            return None
        try:
            ids = {
                identifier(item[k])
                for k in ("call_id", "id")
                if item.get(k) is not None
            }
        except ValueError:
            response.tool_gap = True
            return None
        known = {response.aliases[i] for i in ids if i in response.aliases}
        if not ids or len(known) > 1:
            response.tool_gap = True
            return None
        new_call = not known
        if known:
            previous, ordinal = known.pop()
            if previous != kind:
                response.tool_gap = True
                return None
        elif response.usage is not None:
            response.tool_gap = True
            return None
        else:
            ordinal = response.calls.total() + 1
        if response.usage is None:
            added = len(ids - response.aliases.keys())
            if self.tools + added > MAX_TOOLS:
                response.tool_gap = True
                return None
            self.tools += added
            if new_call:
                response.calls[kind] += 1
            response.aliases.update(dict.fromkeys(ids, (kind, ordinal)))
        return ordinal

    def export(self, span: Span, agent: str) -> None:
        incomplete_hosts = set()
        totals: Counter[str] = Counter()
        missing = set()
        for ordinal, response in enumerate(self.responses.values(), 1):
            span.add_event(names.RESPONSE, response.attributes(ordinal))
            missing.update(response.disputed)
            usage = response.usage or {}
            for key, _, _ in DIRECTIONS:
                value = usage.get(key)
                if isinstance(value, int):
                    totals[key] += value
                else:
                    missing.add(key)
            if response.partial:
                incomplete_hosts.add(response.provider)
        for host, flags in self.contacts.items():
            contact = {names.PROVIDER: host, **flags}
            if host in incomplete_hosts:
                contact[names.PARTIAL] = True
            span.add_event(names.CONTACT, contact)
        if (
            self.partial
            or incomplete_hosts
            or any(n >= MEASUREMENT_LIMIT for n in totals.values())
        ):
            span.set_attribute(names.PARTIAL, True)
        if self.partial:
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
    observed_calls: set[int] = field(default_factory=set)

    def start(self, payload: dict[str, Any]) -> Response | None:
        self.observed_calls.clear()
        self.cumulative.clear()
        self.seen = True
        self.active = self.owner.response(self.host, payload.get("id"), self.transport)
        return self.active

    def observe_tool(self, item: dict[str, Any]) -> None:
        if self.active is None:
            self.owner.gap(self.host)
            return
        ordinal = self.owner.tool(self.active, item)
        if ordinal is not None:
            self.observed_calls.add(ordinal)

    def finish(self, response: Response, usage: dict[str, Any]) -> None:
        response.tool_gap |= len(self.observed_calls) != response.calls.total()
        response.finish(usage)
        self.active = None

    def accept(self, event: dict[str, Any]) -> None:
        if self.transport == JSON:
            self.complete(event)
            return
        kind = event["type"]
        if self.host == OPENAI_HOST:
            if kind == "response.created":
                self.start(fields(event.get("response")))
            elif kind == "response.output_item.done":
                self.observe_tool(event["item"])
            elif kind in {"response.completed", "response.incomplete"}:
                self.complete(fields(event.get("response")))
            elif kind in {"response.failed", "error"}:
                self.reject()
        elif kind == "message_start":
            message = fields(event.get("message"))
            self.start(message)
            self.update_usage(message.get("usage", {}))
        elif kind == "content_block_start":
            self.observe_tool(event["content_block"])
        elif kind == "message_delta":
            self.update_usage(event.get("usage", {}))
        elif kind == "message_stop" and self.active is not None:
            self.finish(self.active, self.cumulative)
        elif kind == "error":
            self.reject()

    def reject(self) -> None:
        self.owner.contacts[self.host][names.REJECTED] = True
        self.owner.gap(self.host)
        self.active = None

    def complete(self, payload: dict[str, Any]) -> None:
        self.owner.contacts[self.host][names.SUCCESS] = True
        response = self.start(payload)
        if response is None:
            return
        items = payload.get("output" if self.host == OPENAI_HOST else "content")
        if isinstance(items, list):
            for item in items:
                self.observe_tool(item)
        else:
            response.tool_gap = True
        self.finish(response, fields(payload.get("usage")))

    def update_usage(self, raw: object) -> None:
        if self.active is None:
            return
        if not isinstance(raw, dict):
            self.active.usage_gap = True
            # Earlier output counts are provisional until the last delta.
            self.cumulative.pop(OUTPUT_TOKENS, None)
            return
        for key in (INPUT_TOKENS, OUTPUT_TOKENS, CACHE_READ, CACHE_CREATION):
            if key in raw:
                value = raw[key]
                self.cumulative[key] = value if measurement(value) else None
