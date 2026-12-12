"""An envelope encodes to one strict JSON line and decodes back, or is rejected."""

from __future__ import annotations

import re

import pytest
from pydantic import ValidationError

from agentmesh.contract.envelope import (
    MAX_ENVELOPE_BYTES,
    Envelope,
    decode_envelope,
    encode_envelope,
)
from agentmesh.contract.errors import ProtocolError
from agentmesh.contract.wire import MAX_COUNT, UnknownFields
from tests.contract.cases import INVALID_NAMES, MALFORMED_BYTES, missing_each_field
from tests.toolkit.checks import failed_fields, failure_types
from tests.toolkit.messages import (
    KNOWN_ID,
    REMOVED,
    UNTRUSTED,
    Raw,
    an_envelope,
    padded,
    sized,
    wire_line,
)


class TestEnvelope:
    def test_envelope_is_one_json_line_with_its_fields_in_order(self) -> None:
        envelope = an_envelope(
            id=KNOWN_ID,
            sender="coordinator",
            target="agent.worker-1",
            payload="hello",
        )

        assert encode_envelope(envelope) == (
            b'{"v":3,"id":"01a258c6-89b3-7527-854f-558b3f537cf6",'
            b'"correlation_id":"01a258c6-89b3-7527-854f-558b3f537cf6",'
            b'"sender":"coordinator","target":"agent.worker-1",'
            b'"payload":"hello","hops":0,"task_id":"01a258c6-89b3-7527-854f-558b3f537cf6","operation_id":"01a258c6-89b3-7527-854f-558b3f537cf6","conversation_id":null,"in_reply_to":null,"kind":"request","done":false}'
        )

    @pytest.mark.parametrize(
        "payload",
        [
            pytest.param("hello", id="plain"),
            pytest.param("", id="empty"),
            pytest.param("one\ntwo\r\nthree", id="multi-line"),
            pytest.param('say "hi" \\ there', id="quotes-and-backslashes"),
            pytest.param("שלום, мир", id="non-english"),
            pytest.param("done 🎉", id="emoji"),
        ],
    )
    def test_envelope_round_trips(self, payload: str) -> None:
        envelope = an_envelope(payload=payload)

        assert decode_envelope(encode_envelope(envelope)) == envelope

    def test_encoded_envelope_has_no_raw_newline(self) -> None:
        envelope = an_envelope(payload="one\ntwo\r\nthree")

        assert b"\n" not in encode_envelope(envelope)

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            pytest.param("target", "worker-1", id="target-bare-name"),
            pytest.param("target", "agent.*", id="target-one-token-wildcard"),
            pytest.param("target", "events.>", id="target-rest-wildcard"),
            pytest.param("id", "not-a-uuid", id="id-text"),
            pytest.param("payload", 7, id="payload-int"),
            pytest.param("payload", b"hello", id="payload-bytes"),
            pytest.param("hops", -1, id="hops-negative"),
            pytest.param("hops", MAX_COUNT + 1, id="hops-over-max"),
            pytest.param("hops", True, id="hops-true"),
            pytest.param("hops", 1.5, id="hops-fraction"),
            pytest.param("done", 1, id="done-int"),
            pytest.param("done", "false", id="done-text"),
            pytest.param("v", True, id="v-true"),
        ],
    )
    def test_invalid_value_fails_creation_naming_the_field(
        self, field: str, value: object
    ) -> None:
        with pytest.raises(ValidationError) as caught:
            an_envelope(**{field: value})

        assert failed_fields(caught.value) == {field}

    @pytest.mark.parametrize("name", INVALID_NAMES)
    def test_invalid_sender_fails_creation_naming_the_field(self, name: object) -> None:
        with pytest.raises(ValidationError) as caught:
            an_envelope(sender=name)

        assert failed_fields(caught.value) == {"sender"}

    @pytest.mark.parametrize("hops", [0, MAX_COUNT])
    def test_hops_at_a_bound_is_accepted(self, hops: int) -> None:
        envelope = an_envelope(hops=hops)

        assert decode_envelope(encode_envelope(envelope)) == envelope

    @pytest.mark.parametrize(
        "data",
        [
            *MALFORMED_BYTES,
            *missing_each_field(an_envelope()),
            pytest.param(wire_line(an_envelope(), extra=1), id="unknown-field"),
            pytest.param(wire_line(an_envelope(), hops="1"), id="hops-text"),
            pytest.param(wire_line(an_envelope(), hops=True), id="hops-true"),
            pytest.param(wire_line(an_envelope(), v=2), id="v-2"),
            pytest.param(wire_line(an_envelope(), v=True), id="v-true"),
            pytest.param(wire_line(an_envelope(), v=1.0), id="v-float"),
            pytest.param(
                wire_line(an_envelope(), payload=Raw(b'"\\ud800"')),
                id="lone-surrogate-escape",
            ),
            pytest.param(
                wire_line(an_envelope(), payload=Raw(b'"\xff"')),
                id="payload-not-utf8",
            ),
            pytest.param(
                padded(wire_line(an_envelope()), MAX_ENVELOPE_BYTES + 1),
                id="over-the-limit",
            ),
        ],
    )
    def test_malformed_bytes_are_rejected(self, data: bytes) -> None:
        with pytest.raises(ProtocolError):
            decode_envelope(data)

    @pytest.mark.parametrize(
        "data",
        [
            pytest.param(
                wire_line(an_envelope(), sender=f"{UNTRUSTED}.x"), id="sender-invalid"
            ),
            pytest.param(wire_line(an_envelope(), hops=UNTRUSTED), id="hops-text"),
            pytest.param(
                wire_line(an_envelope(), **{UNTRUSTED: 1}), id="unknown-field-name"
            ),
        ],
    )
    def test_decode_error_does_not_quote_the_input(self, data: bytes) -> None:
        with pytest.raises(ProtocolError) as caught:
            decode_envelope(data)

        assert UNTRUSTED not in str(caught.value)

    def test_chained_error_does_not_quote_a_rejected_value(self) -> None:
        with pytest.raises(ProtocolError) as caught:
            decode_envelope(wire_line(an_envelope(), hops=UNTRUSTED))

        assert UNTRUSTED not in str(caught.value.__cause__)

    @pytest.mark.parametrize(
        ("data", "message"),
        [
            pytest.param(
                wire_line(an_envelope(), hops="1"), "hops: int_type", id="wrong-type"
            ),
            pytest.param(
                wire_line(an_envelope(), done=REMOVED),
                "missing fields: done",
                id="missing-field",
            ),
            pytest.param(
                wire_line(an_envelope(), extra=1), "unknown field", id="unknown-field"
            ),
            pytest.param(
                wire_line(an_envelope(), sender="a.b", target="worker-1"),
                "sender: not a valid agent name; "
                "target: not a subject of two or more names without wildcards",
                id="every-problem",
            ),
        ],
    )
    def test_decode_error_names_where_and_what(self, data: bytes, message: str) -> None:
        with pytest.raises(ProtocolError, match=f"^{re.escape(message)}$"):
            decode_envelope(data)

    def test_line_at_the_limit_is_accepted(self) -> None:
        envelope = an_envelope()

        assert (
            decode_envelope(padded(wire_line(envelope), MAX_ENVELOPE_BYTES)) == envelope
        )

    def test_envelope_at_the_limit_round_trips(self) -> None:
        envelope = sized(MAX_ENVELOPE_BYTES, an_envelope, encode_envelope)

        assert decode_envelope(encode_envelope(envelope)) == envelope

    @pytest.mark.parametrize(
        "envelope",
        [
            pytest.param(
                sized(MAX_ENVELOPE_BYTES + 1, an_envelope, encode_envelope),
                id="one-byte-over-the-limit",
            ),
            pytest.param(an_envelope(payload="\ud800"), id="payload-not-utf8"),
        ],
    )
    def test_envelope_that_cannot_be_written_fails_encoding(
        self, envelope: Envelope
    ) -> None:
        with pytest.raises(ProtocolError):
            encode_envelope(envelope)

    @pytest.mark.parametrize("field", list(Envelope.model_fields))
    def test_field_cannot_be_assigned(self, field: str) -> None:
        envelope = an_envelope()
        before = envelope.model_dump()

        with pytest.raises(ValidationError) as caught:
            setattr(envelope, field, None)

        assert failure_types(caught.value) == ["frozen_instance"]
        assert envelope.model_dump() == before

    def test_envelope_without_an_id_gets_a_version_7_uuid(self) -> None:
        assert an_envelope().id.version == 7

    def test_envelopes_without_an_id_get_different_ids(self) -> None:
        assert an_envelope().id != an_envelope().id

    def test_unknown_field_is_dropped_when_ignored(self) -> None:
        envelope = an_envelope()

        decoded = decode_envelope(
            wire_line(envelope, extra=1), unknown_fields=UnknownFields.IGNORE
        )

        assert decoded == envelope

    @pytest.mark.parametrize(
        "data",
        [
            pytest.param(wire_line(an_envelope(), hops="1"), id="wrong-type"),
            pytest.param(wire_line(an_envelope(), done=REMOVED), id="missing-field"),
            pytest.param(wire_line(an_envelope(), v=1), id="unknown-version"),
        ],
    )
    def test_ignoring_unknown_fields_still_rejects_a_broken_envelope(
        self, data: bytes
    ) -> None:
        with pytest.raises(ProtocolError):
            decode_envelope(data, unknown_fields=UnknownFields.IGNORE)
