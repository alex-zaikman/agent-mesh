"""Exercise provider framing over real proxy connections."""

import asyncio
import json

import pytest

from tachles.contract.relay import ANTHROPIC_HOST, OPENAI_HOST
from tachles.credentials.observations import (
    MAX_ID,
    MAX_MESSAGE,
    MAX_RECORDS,
    MAX_RESPONSES,
    MAX_TOOLS,
)
from tachles.telemetry import names
from tests.toolkit.provider import (
    chunked_events,
    compressed_frames,
    http_response,
    observed_proxy,
)

UPGRADE = b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
CREATED = b'{"type":"response.created","response":{"id":"one"}}'
ITEM = b'{"type":"response.output_item.done","item":{"type":"function_call","id":"item","call_id":"call"}}'
FINAL = b'{"type":"response.completed","response":{"id":"one","usage":{"input_tokens":11,"output_tokens":2,"input_tokens_details":{"cached_tokens":4}},"output":[{"type":"function_call","call_id":"call"}]}}'
CLAUDE = b""": keepalive\r
data: {"type":"message_start","message":{"id":"msg","usage":{"input_tokens":11,"output_tokens":1,"cache_read_input_tokens":0,"cache_creation_input_tokens":3}}}\r
\r
data: {"type":"content_block_start",
data: "content_block":{"type":"tool_use","id":"tool"}}

data: {"type":"content_block_start","content_block":{"type":"tool_use","id":"tool"}}

data: {"type":"message_delta","usage":{"output_tokens":4}}

data: {"type":"message_delta","usage":{"output_tokens":6}}

data: {"type":"message_stop"}

"""


async def test_compressed_socket_reconnect_and_distinct_equal_responses():
    first = UPGRADE + compressed_frames(CREATED, ITEM, FINAL, FINAL)
    second = UPGRADE + compressed_frames(FINAL, FINAL.replace(b'"one"', b'"two"'))
    async with observed_proxy(OPENAI_HOST, first, second) as (obs, request):
        assert await request(upgrade=True) == first
        assert await request(upgrade=True) == second
    assert [(r.usage, r.calls) for r in obs.responses.values()] == [
        (
            {"input_tokens": 11, "output_tokens": 2, "cached_input_tokens": 4},
            {"function_call": 1},
        )
    ] * 2
    assert not obs.partial


async def test_chunked_compressed_claude_replaces_cumulative_fields():
    wire = chunked_events(CLAUDE)
    async with observed_proxy(ANTHROPIC_HOST, wire) as (obs, request):
        assert await request() == wire
    (response,) = obs.responses.values()
    assert response.usage == {
        "input_tokens": 11,
        "output_tokens": 6,
        "cached_input_tokens": 0,
    }
    assert response.calls == {"tool_use": 1}
    assert response.writes == 3
    assert not obs.partial


async def test_parallel_json_and_sse_preserve_distinct_usage():
    json_reply = http_response(
        b'{"id":"other","usage":{"input_tokens":8,"output_tokens":0},"content":[{"type":"server_tool_use","id":"tool"}]}'
    )
    stream = chunked_events(CLAUDE)
    async with observed_proxy(ANTHROPIC_HOST, stream, json_reply) as (obs, request):
        assert set(await asyncio.gather(request(), request())) == {stream, json_reply}
    assert sorted(
        (r.usage["output_tokens"], r.calls.total()) for r in obs.responses.values()
    ) == [(0, 1), (6, 1)]


@pytest.mark.parametrize(
    "wire",
    [
        http_response(b"{}"),
        http_response(b"invalid"),
        http_response(b"{}", encoding="unknown"),
        http_response(b"x" * (MAX_MESSAGE + 1)),
        http_response(b'{"id":"' + b"x" * (MAX_ID + 1) + b'"}'),
        chunked_events(b'data: {"type":"ping"}\n\n' * (MAX_RECORDS + 1)),
        chunked_events(CLAUDE[:-10]),
    ],
    ids=[
        "missing",
        "malformed",
        "encoding",
        "oversize",
        "identity",
        "records",
        "truncated",
    ],
)
async def test_observation_failure_keeps_bytes_and_marks_gap(wire):
    async with observed_proxy(ANTHROPIC_HOST, wire) as (obs, request):
        assert await request() == wire
    assert obs.partial


async def test_inflated_websocket_limit_never_truncates_tunnel():
    wire = UPGRADE + compressed_frames(b"x" * (MAX_MESSAGE + 1))
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request(upgrade=True) == wire
    assert obs.partial


@pytest.mark.parametrize("invalid", [None, True, -1, 1 << 63, "0"])
async def test_invalid_measurements_do_not_turn_into_zero(invalid):
    wire = http_response(
        json.dumps(
            {
                "id": "one",
                "usage": {"input_tokens": invalid, "output_tokens": 0},
                "output": [{"type": "future_call", "id": "tool"}],
            }
        ).encode()
    )
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        await request()
    (response,) = obs.responses.values()
    assert response.usage == {"output_tokens": 0}
    assert names.TOOLS not in response.attributes(1)


async def test_response_limit_does_not_evict_deduplication_keys():
    events = [
        FINAL.replace(b'"one"', f'"id-{i}"'.encode()) for i in range(MAX_RESPONSES + 1)
    ]
    wire = UPGRADE + compressed_frames(*events)
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request(upgrade=True) == wire
    assert obs.partial
    assert [key for _, key in obs.responses] == [
        f"id-{i}" for i in range(MAX_RESPONSES)
    ]


async def test_tool_limit_preserves_known_calls():
    payload = {
        "id": "one",
        "output": [
            {"type": "custom_tool_call", "call_id": str(i)}
            for i in range(MAX_TOOLS + 1)
        ],
    }
    wire = http_response(json.dumps(payload).encode())
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request() == wire
    (response,) = obs.responses.values()
    assert response.calls == {"custom_tool_call": MAX_TOOLS}
    assert obs.partial


async def test_conflicting_final_keeps_first_measurement_and_reports_gap():
    wire = UPGRADE + compressed_frames(
        FINAL, FINAL.replace(b'"input_tokens":11', b'"input_tokens":19')
    )
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        await request(upgrade=True)
    (response,) = obs.responses.values()
    assert response.usage["input_tokens"] == 11
    assert response.partial


async def test_missing_id_does_not_invent_a_tool_count():
    wire = http_response(
        b'{"id":"msg","content":[{"type":"tool_use"}],"usage":{"input_tokens":4,"output_tokens":1}}'
    )
    async with observed_proxy(ANTHROPIC_HOST, wire) as (obs, request):
        await request()
    (response,) = obs.responses.values()
    assert response.partial
    assert names.TOOLS not in response.attributes(1)


@pytest.mark.parametrize(
    "kind",
    [
        "local_shell_call",
        "tool_search_call",
        "web_search_call",
        "image_generation_call",
    ],
)
async def test_item_identity_counts_one_request_per_response(kind):
    item = {"type": kind, "id": "same"}
    wire = http_response(
        json.dumps(
            {
                "id": "one",
                "output": [item, item],
                "usage": {"input_tokens": 1, "output_tokens": 2},
            }
        ).encode()
    )
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        await request()
    (response,) = obs.responses.values()
    assert response.calls == {kind: 1}
