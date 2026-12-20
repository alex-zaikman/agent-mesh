"""Frames between a bridge and its sidecar encode to one line each, or are rejected."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Callable
from uuid import uuid4

import pytest
from pydantic import ValidationError

from agentmesh.contract.envelope import MAX_ENVELOPE_BYTES, encode_envelope
from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.presets import notification
from agentmesh.contract.protocol import (
    MAX_DETAIL_CHARS,
    MAX_FRAME_BYTES,
    Delegation,
    FailureCode,
    Frame,
    decode_request,
    decode_response,
    encode_frame,
)
from agentmesh.contract.remote import Assignment, Binding, Packet, Wake, packet
from agentmesh.contract.wire import MAX_COUNT, UnknownFields
from tests.contract.cases import MALFORMED_BYTES, missing_each_field
from tests.toolkit.checks import failed_fields
from tests.toolkit.messages import (
    KNOWN_ID,
    REMOVED,
    UNTRUSTED,
    Raw,
    a_delivery,
    a_failure,
    a_send,
    a_sent,
    a_wait,
    a_wait_reply,
    padded,
    received,
    sized,
    wire_line,
)

REQUESTS = [a_send(), a_wait(), a_wait_reply()]
RESPONSES = [a_sent(), a_delivery(), a_failure()]
HELD_GRANT = notification().model_dump(mode="json")
GRANT_WITHOUT_LIMITS = {
    key: value for key, value in HELD_GRANT.items() if key != "limits"
}
GRANT_WITH_UNKNOWN = {**HELD_GRANT, "extra": 1}

INVALID_REQUEST_VALUES = [
    pytest.param(a_send, "id", -1, id="id-negative"),
    pytest.param(a_send, "id", MAX_COUNT + 1, id="id-over-max"),
    pytest.param(a_send, "id", True, id="id-true"),
    pytest.param(a_send, "id", "1", id="id-text"),
    pytest.param(a_wait, "timeout", -1.0, id="timeout-negative"),
    pytest.param(a_wait, "timeout", math.inf, id="timeout-infinite"),
    pytest.param(a_wait, "timeout", "30", id="timeout-text"),
]

INVALID_RESPONSE_VALUES = [
    pytest.param(a_failure, "id", -1, id="failure-id-negative"),
    pytest.param(a_failure, "code", "refused", id="code-unknown"),
    pytest.param(
        a_failure, "detail", "x" * (MAX_DETAIL_CHARS + 1), id="detail-over-limit"
    ),
    pytest.param(a_delivery, "message", "hello", id="message-text"),
]


class TestWireProtocol:
    @pytest.mark.parametrize(
        ("frame", "line"),
        [
            pytest.param(
                a_send(id=1, payload="hello"),
                b'{"type":"send","id":1,'
                b'"operation_id":"01a258c6-89b3-7527-854f-558b3f537cf6",'
                b'"conversation_id":"01a258c6-89b3-7527-854f-558b3f537cf6",'
                b'"in_reply_to":"01a258c6-89b3-7527-854f-558b3f537cf6",'
                b'"action":"result","payload":"hello"}\n',
                id="send",
            ),
            pytest.param(
                a_sent(id=1, message_id=KNOWN_ID),
                b'{"type":"sent","id":1,"receipt":{'
                b'"message_id":"01a258c6-89b3-7527-854f-558b3f537cf6",'
                b'"trace_id":"01a258c689b37527854f558b3f537cf6","operation_id":"01a258c6-89b3-7527-854f-558b3f537cf6","task_id":"01a258c6-89b3-7527-854f-558b3f537cf6","conversation_id":"01a258c6-89b3-7527-854f-558b3f537cf6","status":"closed","actions":[]}}\n',
                id="sent",
            ),
            pytest.param(
                a_wait(id=2, timeout=30.0),
                b'{"type":"wait","id":2,"timeout":30.0}\n',
                id="wait",
            ),
            pytest.param(
                a_wait_reply(id=3, timeout=30.0),
                b'{"type":"wait_reply","id":3,"timeout":30.0,'
                b'"in_reply_to":"01a258c6-89b3-7527-854f-558b3f537cf6"}\n',
                id="wait-reply",
            ),
            pytest.param(
                a_delivery(
                    id=2,
                    message=received(
                        id=KNOWN_ID,
                        sender="worker-1",
                        target="agent.coordinator",
                        payload="hi",
                        hops=1,
                    ),
                ),
                b'{"type":"delivery","id":2,"message":{'
                b'"id":"01a258c6-89b3-7527-854f-558b3f537cf6",'
                b'"trace_id":"01a258c689b37527854f558b3f537cf6","sender":"worker-1",'
                b'"target":"agent.coordinator","payload":"hi","hops":1,"task_id":"01a258c6-89b3-7527-854f-558b3f537cf6","operation_id":"01a258c6-89b3-7527-854f-558b3f537cf6","conversation_id":"01a258c6-89b3-7527-854f-558b3f537cf6","in_reply_to":null,"kind":"request","done":false,"delivery_attempt":1,"actions":[],"status":"waiting","grant":null}}\n',
                id="delivery",
            ),
            pytest.param(
                a_failure(
                    id=1,
                    code=FailureCode.SEND_REFUSED,
                    detail="'coordinator' may not send to 'agent.worker-2'",
                ),
                b'{"trace_id":null,"type":"failure","id":1,"code":"send_refused",'
                b"\"detail\":\"'coordinator' may not send to 'agent.worker-2'\"}\n",
                id="failure",
            ),
        ],
    )
    def test_frame_is_its_documented_line(self, frame: Frame, line: bytes) -> None:
        assert encode_frame(frame) == line

    @pytest.mark.parametrize(
        "request_frame",
        [
            pytest.param(a_send(), id="send"),
            pytest.param(
                a_send(action=Delegation(delegate_to="worker")), id="send-child"
            ),
            pytest.param(a_wait(timeout=30.0), id="wait-30"),
            pytest.param(a_wait(timeout=0.0), id="wait-zero"),
        ],
    )
    def test_request_round_trips(self, request_frame: Frame) -> None:
        assert decode_request(encode_frame(request_frame)) == request_frame

    def test_whole_number_timeout_is_accepted(self) -> None:
        assert decode_request(wire_line(a_wait(), timeout=30)) == a_wait(timeout=30.0)

    @pytest.mark.parametrize(
        "response",
        [
            pytest.param(a_sent(), id="sent"),
            pytest.param(a_delivery(), id="delivery"),
            pytest.param(
                a_delivery(message=received(grant=notification())),
                id="delivery-grant",
            ),
            pytest.param(a_delivery(message=None), id="delivery-no-message"),
            pytest.param(a_failure(code=FailureCode.SEND_REFUSED), id="send-refused"),
            pytest.param(
                a_failure(code=FailureCode.INVALID_REQUEST, id=None),
                id="failure-null-id",
            ),
            pytest.param(a_failure(code=FailureCode.INTERNAL), id="internal"),
        ],
    )
    def test_response_round_trips(self, response: Frame) -> None:
        assert decode_response(encode_frame(response)) == response

    @pytest.mark.parametrize(
        ("frame", "decode"),
        [
            pytest.param(a_send(id=0), decode_request, id="id-zero"),
            pytest.param(a_send(id=MAX_COUNT), decode_request, id="id-max"),
            pytest.param(a_wait(timeout=0.0), decode_request, id="timeout-zero"),
            pytest.param(
                a_failure(detail="x" * MAX_DETAIL_CHARS),
                decode_response,
                id="detail-at-limit",
            ),
        ],
    )
    def test_value_at_a_bound_is_accepted(
        self, frame: Frame, decode: Callable[[bytes], Frame]
    ) -> None:
        assert decode(encode_frame(frame)) == frame

    @pytest.mark.parametrize(
        ("build", "field", "value"),
        [*INVALID_REQUEST_VALUES, *INVALID_RESPONSE_VALUES],
    )
    def test_invalid_value_fails_creation_naming_the_field(
        self, build: Callable[..., Frame], field: str, value: object
    ) -> None:
        with pytest.raises(ValidationError) as caught:
            build(**{field: value})

        assert failed_fields(caught.value) == {field}

    def test_frame_at_the_limit_round_trips(self) -> None:
        frame = sized(MAX_FRAME_BYTES, a_send, encode_frame)

        assert decode_request(encode_frame(frame)) == frame

    def test_frame_over_the_limit_fails_encoding(self) -> None:
        frame = sized(MAX_FRAME_BYTES + 1, a_send, encode_frame)

        with pytest.raises(ProtocolError):
            encode_frame(frame)

    def test_delivery_of_an_envelope_at_its_limit_fits_in_a_frame(self) -> None:
        message = sized(MAX_ENVELOPE_BYTES, received, encode_envelope)
        delivery = a_delivery(id=MAX_COUNT, message=message)

        assert decode_response(encode_frame(delivery)) == delivery

    @pytest.mark.parametrize("decode", [decode_request, decode_response])
    @pytest.mark.parametrize("data", MALFORMED_BYTES)
    def test_malformed_bytes_are_rejected(
        self, decode: Callable[[bytes], Frame], data: bytes
    ) -> None:
        with pytest.raises(ProtocolError):
            decode(data)

    @pytest.mark.parametrize(
        "data",
        [
            *missing_each_field(a_send()),
            *missing_each_field(a_wait()),
            pytest.param(wire_line(a_send(), extra=1), id="unknown-field"),
            pytest.param(wire_line(a_send(), type="shout"), id="unknown-type"),
            pytest.param(
                wire_line(a_wait(), timeout=Raw(b"1e999")), id="timeout-1e999"
            ),
            pytest.param(
                padded(wire_line(a_send()), MAX_FRAME_BYTES + 1), id="over-the-limit"
            ),
        ],
    )
    def test_malformed_request_is_rejected(self, data: bytes) -> None:
        with pytest.raises(ProtocolError):
            decode_request(data)

    @pytest.mark.parametrize(
        "data",
        [
            *missing_each_field(a_sent()),
            *missing_each_field(a_delivery()),
            *missing_each_field(a_failure()),
            pytest.param(wire_line(a_sent(), extra=1), id="unknown-field"),
            pytest.param(wire_line(a_sent(), type="shout"), id="unknown-type"),
            pytest.param(
                padded(wire_line(a_sent()), MAX_FRAME_BYTES + 1), id="over-the-limit"
            ),
        ],
    )
    def test_malformed_response_is_rejected(self, data: bytes) -> None:
        with pytest.raises(ProtocolError):
            decode_response(data)

    @pytest.mark.parametrize(("build", "field", "value"), INVALID_REQUEST_VALUES)
    def test_invalid_request_value_as_json_is_rejected(
        self, build: Callable[..., Frame], field: str, value: object
    ) -> None:
        with pytest.raises(ProtocolError):
            decode_request(wire_line(build(), **{field: value}))

    @pytest.mark.parametrize(("build", "field", "value"), INVALID_RESPONSE_VALUES)
    def test_invalid_response_value_as_json_is_rejected(
        self, build: Callable[..., Frame], field: str, value: object
    ) -> None:
        with pytest.raises(ProtocolError):
            decode_response(wire_line(build(), **{field: value}))

    @pytest.mark.parametrize(
        ("data", "decode"),
        [
            pytest.param(
                wire_line(a_send(), id=UNTRUSTED), decode_request, id="request-field"
            ),
            pytest.param(
                wire_line(a_send(), payload=UNTRUSTED, type=REMOVED),
                decode_request,
                id="request-without-type",
            ),
            pytest.param(
                wire_line(a_send(), type=UNTRUSTED), decode_request, id="unknown-type"
            ),
            pytest.param(
                wire_line(a_send(), **{UNTRUSTED: 1}),
                decode_request,
                id="unknown-field-name",
            ),
            pytest.param(
                wire_line(a_sent(), id=UNTRUSTED), decode_response, id="response-field"
            ),
            pytest.param(
                wire_line(
                    a_delivery(),
                    message=Raw(wire_line(received(), **{UNTRUSTED: 1})),
                ),
                decode_response,
                id="embedded-unknown-field-name",
            ),
            pytest.param(
                wire_line(
                    a_delivery(), message=Raw(wire_line(received(), hops=UNTRUSTED))
                ),
                decode_response,
                id="embedded-envelope-field",
            ),
        ],
    )
    def test_decode_error_does_not_quote_the_input(
        self, data: bytes, decode: Callable[[bytes], Frame]
    ) -> None:
        with pytest.raises(ProtocolError) as caught:
            decode(data)

        assert UNTRUSTED not in str(caught.value)

    @pytest.mark.parametrize(
        ("data", "decode"),
        [
            pytest.param(
                wire_line(a_send(), id=UNTRUSTED), decode_request, id="request"
            ),
            pytest.param(
                wire_line(a_sent(), id=UNTRUSTED), decode_response, id="response"
            ),
        ],
    )
    def test_chained_error_does_not_quote_a_rejected_value(
        self, data: bytes, decode: Callable[[bytes], Frame]
    ) -> None:
        with pytest.raises(ProtocolError) as caught:
            decode(data)

        assert UNTRUSTED not in str(caught.value.__cause__)

    @pytest.mark.parametrize(
        ("data", "decode", "message"),
        [
            pytest.param(
                wire_line(a_send(), action=REMOVED),
                decode_request,
                "send: missing fields: action",
                id="missing-field",
            ),
            pytest.param(
                wire_line(a_send(), type="shout"),
                decode_request,
                "union_tag_invalid",
                id="unknown-type",
            ),
            pytest.param(
                wire_line(a_delivery(), message=Raw(wire_line(received(), hops=True))),
                decode_response,
                "delivery.message.hops: int_type",
                id="embedded-field",
            ),
        ],
    )
    def test_decode_error_names_where_and_what(
        self, data: bytes, decode: Callable[[bytes], Frame], message: str
    ) -> None:
        with pytest.raises(ProtocolError, match=f"^{re.escape(message)}$"):
            decode(data)

    @pytest.mark.parametrize(
        ("frame", "decode"),
        [
            pytest.param(a_send(), decode_request, id="request"),
            pytest.param(a_sent(), decode_response, id="response"),
        ],
    )
    def test_line_at_the_limit_is_accepted(
        self, frame: Frame, decode: Callable[[bytes], Frame]
    ) -> None:
        assert decode(padded(wire_line(frame), MAX_FRAME_BYTES)) == frame

    @pytest.mark.parametrize("response", RESPONSES)
    def test_response_is_not_a_request(self, response: Frame) -> None:
        with pytest.raises(ProtocolError):
            decode_request(encode_frame(response))

    @pytest.mark.parametrize("request_frame", REQUESTS)
    def test_request_is_not_a_response(self, request_frame: Frame) -> None:
        with pytest.raises(ProtocolError):
            decode_response(encode_frame(request_frame))

    @pytest.mark.parametrize(
        "message",
        [
            *missing_each_field(received()),
            pytest.param(wire_line(received(), hops=True), id="hops-true"),
            pytest.param(wire_line(received(), sender="a.b"), id="sender-invalid"),
            pytest.param(
                wire_line(received(), target="worker-1"), id="target-bare-name"
            ),
        ],
    )
    def test_delivery_of_a_broken_envelope_is_rejected(self, message: bytes) -> None:
        with pytest.raises(ProtocolError):
            decode_response(wire_line(a_delivery(), message=Raw(message)))

    @pytest.mark.parametrize(
        "grant",
        [
            pytest.param(GRANT_WITHOUT_LIMITS, id="missing-limits"),
            pytest.param(GRANT_WITH_UNKNOWN, id="unknown-field"),
        ],
    )
    def test_bridge_rejects_an_incomplete_nested_grant(
        self, grant: dict[str, object]
    ) -> None:
        message = received(grant=notification())

        with pytest.raises(ProtocolError):
            decode_response(
                wire_line(a_delivery(), message=Raw(wire_line(message, grant=grant)))
            )

    @pytest.mark.parametrize(
        "grant",
        [
            pytest.param(GRANT_WITHOUT_LIMITS, id="missing-limits"),
            pytest.param(GRANT_WITH_UNKNOWN, id="unknown-field"),
        ],
    )
    def test_remote_worker_rejects_an_incomplete_nested_grant(
        self, grant: dict[str, object]
    ) -> None:
        wake = received(grant=notification())
        frame = Packet(
            lease=1,
            worker=True,
            source="owner",
            destination="peer",
            binding=Binding(owner="owner", name="peer", requester="manager"),
            generation=KNOWN_ID,
            peer=KNOWN_ID,
            index=0,
            body=Wake(assignment=Assignment.for_wake(uuid4(), wake), wake=wake),
        )
        broken = frame.model_dump(mode="json")
        broken["body"]["wake"]["grant"] = grant

        with pytest.raises(ProtocolError):
            packet(json.dumps(broken).encode())

    @pytest.mark.parametrize(
        ("frame", "decode"),
        [
            *[pytest.param(frame, decode_request, id=frame.type) for frame in REQUESTS],
            *[
                pytest.param(frame, decode_response, id=frame.type)
                for frame in RESPONSES
            ],
        ],
    )
    def test_unknown_field_is_dropped_when_ignored(
        self, frame: Frame, decode: Callable[..., Frame]
    ) -> None:
        decoded = decode(wire_line(frame, extra=1), unknown_fields=UnknownFields.IGNORE)

        assert decoded == frame

    def test_unknown_field_in_a_delivered_envelope_is_dropped_when_ignored(
        self,
    ) -> None:
        delivery = a_delivery()
        line = wire_line(delivery, message=Raw(wire_line(delivery.message, extra=1)))

        decoded = decode_response(line, unknown_fields=UnknownFields.IGNORE)

        assert decoded == delivery

    @pytest.mark.parametrize(
        ("data", "decode"),
        [
            pytest.param(
                wire_line(a_send(), id="1"), decode_request, id="request-wrong-type"
            ),
            pytest.param(
                wire_line(a_send(), action=REMOVED),
                decode_request,
                id="request-missing-field",
            ),
            pytest.param(
                wire_line(a_sent(), id="1"), decode_response, id="response-wrong-type"
            ),
            pytest.param(
                wire_line(a_sent(), receipt=REMOVED),
                decode_response,
                id="response-missing-field",
            ),
            pytest.param(
                wire_line(
                    a_delivery(), message=Raw(wire_line(received(), hops=REMOVED))
                ),
                decode_response,
                id="embedded-missing-field",
            ),
        ],
    )
    def test_ignoring_unknown_fields_still_rejects_a_broken_frame(
        self, data: bytes, decode: Callable[..., Frame]
    ) -> None:
        with pytest.raises(ProtocolError):
            decode(data, unknown_fields=UnknownFields.IGNORE)

    @pytest.mark.parametrize(
        "changes",
        [
            {"action": None},
            {"action": {}},
            {"action": True},
            {"action": "not a kind"},
            {"conversation_id": None},
            {"in_reply_to": None},
            {"operation_id": None},
        ],
    )
    def test_missing_authority_or_invalid_action_is_rejected_even_in_ignore_mode(
        self, changes: dict
    ) -> None:
        with pytest.raises(ProtocolError):
            decode_request(wire_line(a_send(), **changes), UnknownFields.IGNORE)


@pytest.mark.parametrize("field", ["trace_id", "span_id", "traceparent"])
def test_request_cannot_supply_a_parent(field):
    original = a_send()
    data = wire_line(original, **{field: KNOWN_ID.hex})
    with pytest.raises(ProtocolError):
        decode_request(data)
    assert decode_request(data, UnknownFields.IGNORE) == original
