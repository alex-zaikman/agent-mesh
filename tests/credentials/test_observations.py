"""Exercise provider framing over real proxy connections."""

import asyncio
import gzip
import json

import pytest
from websockets.frames import OP_PING, Frame

from tachles.contract.relay import ANTHROPIC_HOST, OPENAI_HOST
from tachles.credentials.framing import Exchange
from tachles.credentials.observations import (
    JSON,
    MAX_BYTES,
    MAX_ID,
    MAX_MESSAGE,
    MAX_RECORDS,
    MAX_RESPONSES,
    MAX_STREAMS,
    MAX_TOOLS,
    Observations,
)
from tachles.telemetry import context as ot
from tachles.telemetry import names
from tachles.telemetry.usage import MEASUREMENT_LIMIT
from tests.toolkit.provider import (
    OpenStream,
    chunked_events,
    compressed_frames,
    http_response,
    observed_proxy,
)

pytest_plugins = ["tests.toolkit.telemetry"]

UPGRADE = b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n"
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


@pytest.mark.parametrize(
    ("events", "prior"),
    [
        ([b'{"type":"response.completed","response":{"output":[]}}'], []),
        ([b'{"type":"response.completed","response":null}'], []),
        (
            [CREATED, b'{"type":"response.created","response":{"id":""}}', ITEM],
            [(None, {}, True)],
        ),
        (
            [
                b'{"type":"response.completed","response":{"id":"bad","usage":"invalid","output":[]}}'
            ],
            [({}, {}, True)],
        ),
    ],
    ids=["missing-id", "null-response", "orphan-tool", "malformed-usage"],
)
async def test_invalid_response_keeps_later_socket_measurements(
    events, prior, recording
):
    wire = UPGRADE + compressed_frames(*events, FINAL.replace(b'"one"', b'"next"'))
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request(upgrade=True) == wire
    assert [(r.usage, r.calls, r.partial) for r in obs.responses.values()] == [
        *prior,
        (
            {"input_tokens": 11, "output_tokens": 2, "cached_input_tokens": 4},
            {"function_call": 1},
            False,
        ),
    ]
    with ot.operation("attempt") as span:
        obs.export(span, "worker")
    (attempt,) = recording.matching("attempt")
    assert attempt.attributes == {names.PARTIAL: True}
    assert {
        p.attributes[names.DIRECTION]: p.value for p in recording.points(names.TOKENS)
    } == {"input": 11, "output": 2, "cached": 4}


async def test_null_start_usage_keeps_later_claude_measurements():
    wire = chunked_events(
        b'data: {"type":"message_start","message":{"id":"m","usage":null}}\n\n'
        b'data: {"type":"message_delta","usage":{"output_tokens":3}}\n\n'
        b'data: {"type":"message_stop"}\n\n'
    )
    async with observed_proxy(ANTHROPIC_HOST, wire) as (obs, request):
        assert await request() == wire
    (response,) = obs.responses.values()
    assert response.partial
    assert response.usage == {"output_tokens": 3}


@pytest.mark.parametrize(
    ("stream", "partial"),
    [(CLAUDE, False), (CLAUDE.replace(b'{"output_tokens":4}', b"null"), True)],
    ids=["complete", "recovered-after-missing-usage"],
)
async def test_chunked_compressed_claude_replaces_cumulative_fields(stream, partial):
    wire = chunked_events(stream)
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
    assert response.partial is partial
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


async def test_compressed_frame_overflow_stops_observing_reconnects():
    wire = UPGRADE + compressed_frames(b"x" * (2 * MAX_MESSAGE))
    follow = UPGRADE + compressed_frames(FINAL)
    async with observed_proxy(OPENAI_HOST, wire, follow) as (obs, request):
        assert await request(upgrade=True) == wire
        assert await request(upgrade=True) == follow
    assert obs.partial
    assert not obs.responses


async def test_empty_control_frames_exhaust_records_without_affecting_forwarding():
    ping = Frame(OP_PING, b"").serialize(mask=False)
    wire = UPGRADE + ping * MAX_RECORDS + compressed_frames(FINAL)
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request(upgrade=True) == wire
    assert obs.partial
    assert not obs.responses


async def test_compressed_sse_dispatches_small_events_across_inflation_blocks():
    delta = (
        b'data: {"type":"response.output_text.delta","delta":"' + b"x" * 240 + b'"}\n\n'
    )
    body = delta * (MAX_MESSAGE // len(delta) + 1) + b"data: " + FINAL + b"\n\n"
    wire = http_response(
        gzip.compress(body), content_type="text/event-stream", encoding="gzip"
    )
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request() == wire
    (response,) = obs.responses.values()
    assert response.usage["input_tokens"] == 11
    assert not obs.partial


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


@pytest.mark.parametrize(
    "ids, known", [(range(MAX_TOOLS + 1), MAX_TOOLS), (["x" * (MAX_ID + 1)], 0)]
)
async def test_tool_limit_preserves_known_calls_and_usage(ids, known, recording):
    payload = {
        "id": "one",
        "usage": {"input_tokens": 7, "output_tokens": 1},
        "output": [{"type": "custom_tool_call", "call_id": str(i)} for i in ids],
    }
    wire = http_response(json.dumps(payload).encode())
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request() == wire
    (response,) = obs.responses.values()
    assert response.calls["custom_tool_call"] == known
    assert response.usage == {"input_tokens": 7, "output_tokens": 1}
    assert response.partial
    with ot.operation("attempt") as span:
        obs.export(span, "worker")
    (attempt,) = recording.matching("attempt")
    assert attempt.attributes[names.PARTIAL]
    assert attempt.attributes[names.INPUT] == 7
    assert attempt.attributes[names.OUTPUT] == 1


async def test_conflicting_final_keeps_first_measurement_and_reports_gap(recording):
    wire = UPGRADE + compressed_frames(
        FINAL, FINAL.replace(b'"input_tokens":11', b'"input_tokens":19')
    )
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        await request(upgrade=True)
    (response,) = obs.responses.values()
    assert response.usage["input_tokens"] == 11
    assert response.partial
    with ot.operation("attempt") as span:
        obs.export(span, "worker")
    (attempt,) = recording.matching("attempt")
    assert attempt.attributes == {names.PARTIAL: True, names.OUTPUT: 2, names.CACHED: 4}
    assert {
        p.attributes[names.DIRECTION]: p.value for p in recording.points(names.TOKENS)
    } == {"input": 11, "output": 2, "cached": 4}


@pytest.mark.parametrize(
    ("output", "usages", "expected"),
    [
        ([{"type": "message"}], [None], {names.TOOLS: 0}),
        (
            [],
            [
                {"input_tokens": 3, "output_tokens": 0},
                {"input_tokens": 4, "output_tokens": 0},
            ],
            {names.TOOLS: 0, names.INPUT: 3, names.OUTPUT: 0},
        ),
        ([{"type": "future_call"}], [None], {}),
    ],
    ids=["missing-usage", "disputed-input", "unclassified-output"],
)
async def test_tool_coverage_is_independent_of_usage(
    output, usages, expected, recording
):
    wires = [
        http_response(
            json.dumps({"id": "one", "output": output, "usage": usage}).encode()
        )
        for usage in usages
    ]
    async with observed_proxy(OPENAI_HOST, *wires) as (obs, request):
        for wire in wires:
            assert await request() == wire
    with ot.operation("attempt") as span:
        obs.export(span, "worker")
    (attempt,) = recording.matching("attempt")
    (response,) = [e for e in attempt.events if e.name == names.RESPONSE]
    assert response.attributes == {
        names.PROVIDER: OPENAI_HOST,
        names.TRANSPORT: JSON,
        names.ORDINAL: 1,
        names.PARTIAL: True,
        **expected,
    }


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


@pytest.mark.parametrize("invalid", [b'{"output_tokens":false}', b"null"])
async def test_invalid_last_delta_does_not_export_stale_output(invalid):
    wire = chunked_events(CLAUDE.replace(b'{"output_tokens":6}', invalid))
    async with observed_proxy(ANTHROPIC_HOST, wire) as (obs, request):
        assert await request() == wire
    (response,) = obs.responses.values()
    assert response.partial
    assert response.usage == {"input_tokens": 11, "cached_input_tokens": 0}


async def test_failed_then_completed_socket_retains_both_signals():
    wire = UPGRADE + compressed_frames(b'{"type":"error"}', FINAL)
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request(upgrade=True) == wire
    flags = obs.contacts[OPENAI_HOST]
    assert flags[names.REJECTED] and flags[names.SUCCESS] and flags[names.PARTIAL]
    assert names.HTTP_STATUS not in flags


async def test_truncated_headers_leave_incomplete_contact():
    wire = b"HTTP/1.1 200"
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request() == b""
    assert obs.contacts[OPENAI_HOST][names.PARTIAL]
    assert obs.partial


async def test_decoded_budget_is_shared_across_compressed_streams():
    wire = chunked_events((b":" + b"x" * 65532 + b"\n\n") * 15 + CLAUDE)
    count = MAX_BYTES // (65535 * 15 + len(CLAUDE)) + 1
    async with observed_proxy(ANTHROPIC_HOST, *([wire] * count)) as (obs, request):
        for _ in range(count):
            assert await request() == wire
    assert obs.partial and obs.remaining <= 0
    (response,) = obs.responses.values()
    assert response.usage["output_tokens"] == 6


async def test_truncated_next_frame_marks_gap_after_completed_response():
    wire = UPGRADE + compressed_frames(FINAL, CREATED)[:-1]
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request(upgrade=True) == wire
    assert obs.partial
    (response,) = obs.responses.values()
    assert response.usage["input_tokens"] == 11


async def test_conflicting_terminal_cannot_add_a_second_tool():
    wire = UPGRADE + compressed_frames(FINAL, FINAL.replace(b'"call"', b'"other"'))
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request(upgrade=True) == wire
    (response,) = obs.responses.values()
    assert response.partial
    assert response.calls == {"function_call": 1}


def test_active_stream_capacity_recovers_when_one_exchange_closes():
    obs = Observations()
    exchanges = [
        Exchange(obs, OPENAI_HOST, "POST /v1/responses HTTP/1.1", {})
        for _ in range(MAX_STREAMS + 2)
    ]
    headers = {"content-type": "application/json"}
    for exchange in exchanges[:-1]:
        exchange.begin("HTTP/1.1 200 OK", headers)
    exchanges[-2].feed(b'{"id":"overflow"}')
    exchanges[-2].close()
    assert obs.partial
    assert not obs.responses
    exchanges[0].close()
    exchanges[-1].begin("HTTP/1.1 200 OK", headers)
    exchanges[-1].feed(
        b'{"id":"recovered","usage":{"input_tokens":7,"output_tokens":0}}'
    )
    for exchange in exchanges[1:]:
        exchange.close()
    (response,) = obs.responses.values()
    assert response.usage["input_tokens"] == 7


def test_exhausted_budget_stops_an_already_open_compressed_decoder():
    obs = Observations(remaining=3)
    plain, compressed = [
        Exchange(obs, OPENAI_HOST, "POST /v1/responses HTTP/1.1", {}) for _ in range(2)
    ]
    fields = {"content-type": "text/event-stream"}
    plain.begin("HTTP/1.1 200 OK", fields)
    compressed.begin("HTTP/1.1 200 OK", {**fields, "content-encoding": "gzip"})
    plain.feed(b"abcd")
    compressed.feed(gzip.compress(b"x" * (MAX_MESSAGE + 1)))
    plain.close()
    compressed.close()
    assert obs.partial and obs.remaining == 0


@pytest.mark.parametrize("host", [OPENAI_HOST, ANTHROPIC_HOST])
async def test_absent_items_do_not_imply_zero_requests(host):
    wire = http_response(b'{"id":"one","usage":{"input_tokens":7,"output_tokens":1}}')
    async with observed_proxy(host, wire) as (obs, request):
        assert await request() == wire
    (response,) = obs.responses.values()
    assert names.TOOLS not in response.attributes(1)
    assert response.partial
    assert response.usage["input_tokens"] == 7


async def test_terminal_replay_cannot_remove_a_tool():
    replay = json.loads(FINAL)
    replay["response"]["output"] = []
    wire = UPGRADE + compressed_frames(FINAL, json.dumps(replay).encode())
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request(upgrade=True) == wire
    (response,) = obs.responses.values()
    assert response.partial
    assert response.calls == {"function_call": 1}


@pytest.mark.parametrize(
    ("extra", "expected"),
    [(0, {"input": MEASUREMENT_LIMIT - 1, "output": 2}), (1, {"output": 2})],
)
async def test_aggregate_overflow_preserves_valid_directions(
    extra, expected, recording
):
    values = [MEASUREMENT_LIMIT - 1, extra]
    wires = [
        http_response(
            json.dumps(
                {
                    "id": str(i),
                    "output": [],
                    "usage": {"input_tokens": n, "output_tokens": 1},
                }
            ).encode()
        )
        for i, n in enumerate(values)
    ]
    async with observed_proxy(OPENAI_HOST, *wires) as (obs, request):
        for wire in wires:
            assert await request() == wire
    with ot.operation("attempt") as span:
        obs.export(span, "worker")
    (attempt,) = recording.matching("attempt")
    assert [
        e.attributes[names.INPUT] for e in attempt.events if e.name == names.RESPONSE
    ] == values
    assert attempt.attributes.get(names.INPUT) == expected.get("input")
    assert attempt.attributes[names.OUTPUT] == 2
    assert attempt.attributes.get(names.PARTIAL, False) == ("input" not in expected)
    assert {
        p.attributes[names.DIRECTION]: p.value for p in recording.points(names.TOKENS)
    } == expected


async def test_truncated_chunked_json_never_commits_unfinished_usage():
    wire = OpenStream(
        b'{"id":"one","usage":{"input_tokens":9,"output_tokens":0},"output":[]}',
        "application/json",
    ).prefix
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request() == wire
    assert obs.partial
    assert not obs.responses


def test_pending_compressed_frame_cannot_spend_another_streams_budget():
    obs = Observations(remaining=1024)
    socket = Exchange(
        obs,
        OPENAI_HOST,
        "GET /v1/responses HTTP/1.1",
        {"sec-websocket-extensions": "permessage-deflate"},
    )
    other = Exchange(obs, OPENAI_HOST, "POST /v1/responses HTTP/1.1", {})
    socket.begin(
        "HTTP/1.1 101 Switching Protocols",
        {"sec-websocket-extensions": "permessage-deflate"},
    )
    other.begin("HTTP/1.1 200 OK", {"content-type": "text/event-stream"})
    wire = compressed_frames(b"x" * 900)
    socket.feed(wire[:-1])
    other.feed(b":" + b"a" * (obs.remaining - 4) + b"\n\n")
    socket.feed(wire[-1:])
    socket.close()
    other.close()
    assert obs.partial
    assert obs.remaining == 1


@pytest.mark.parametrize(
    ("replay", "partial"),
    [(CLAUDE, False), (CLAUDE.replace(b'"type":"tool_use"', b'"type":"text"'), True)],
    ids=["identical", "missing-tool"],
)
async def test_claude_replay_compares_distinct_requests(replay, partial):
    wires = [chunked_events(CLAUDE), chunked_events(replay)]
    async with observed_proxy(ANTHROPIC_HOST, *wires) as (obs, request):
        for wire in wires:
            assert await request() == wire
    (response,) = obs.responses.values()
    assert response.calls == {"tool_use": 1}
    assert response.partial is partial


@pytest.mark.parametrize(
    ("comments", "accepted"), [(MAX_RECORDS - 1, True), (MAX_RECORDS, False)]
)
async def test_sse_comments_consume_one_record_each(comments, accepted):
    body = b":ping\n\n" * comments + b"data: " + FINAL + b"\n\n"
    wire = http_response(
        gzip.compress(body), content_type="text/event-stream", encoding="gzip"
    )
    async with observed_proxy(OPENAI_HOST, wire) as (obs, request):
        assert await request() == wire
    assert bool(obs.responses) is accepted
    assert obs.partial is not accepted
