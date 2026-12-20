"""The generated wire schema describes every wire shape, closed and complete."""

from __future__ import annotations

import json

import pytest

from agentmesh.contract.conversation import CustomKind
from agentmesh.contract.envelope import Envelope, encode_envelope
from agentmesh.contract.protocol import (
    Delegation,
    Delivery,
    Failure,
    Request,
    Response,
    Send,
    Sent,
    Wait,
    encode_frame,
    wire_schema,
)
from tests.contract.cases import missing_each_field
from tests.toolkit.checks import wire_validator
from tests.toolkit.messages import (
    a_delivery,
    a_failure,
    a_send,
    a_sent,
    a_wait,
    a_wait_reply,
    an_envelope,
)

ENVELOPE = Envelope.__name__
REQUEST = Request.__name__
RESPONSE = Response.__name__


class TestWireSchema:
    def test_schema_defines_the_envelope_both_unions_and_every_frame(self) -> None:
        frames = {frame.__name__ for frame in (Send, Wait, Sent, Delivery, Failure)}

        assert {ENVELOPE, REQUEST, RESPONSE, *frames} <= wire_schema()["$defs"].keys()

    def test_received_grant_requires_a_closed_conversation_including_limits(
        self,
    ) -> None:
        received = wire_schema()["$defs"]["Received"]
        grant = received["properties"]["grant"]["anyOf"][0]

        assert "grant" in received["required"]
        assert (sorted(grant["required"]), grant["additionalProperties"]) == (
            sorted(grant["properties"]),
            False,
        )
        assert "limits" in grant["required"]
        assert grant["properties"]["rules"]["type"] == "object"
        assert grant["properties"]["limits"]["type"] == "object"
        assert "$ref" not in grant["properties"]["rules"]
        assert "$ref" not in grant["properties"]["limits"]

    def test_every_object_requires_all_its_fields_and_allows_no_other(self) -> None:
        objects = {
            name: definition
            for name, definition in wire_schema()["$defs"].items()
            if definition.get("type") == "object"
        }

        assert {
            name: (sorted(definition["required"]), definition["additionalProperties"])
            for name, definition in objects.items()
        } == {
            name: (sorted(definition["properties"]), False)
            for name, definition in objects.items()
        }

    @pytest.mark.parametrize("union", [REQUEST, RESPONSE])
    def test_frame_union_is_chosen_by_type(self, union: str) -> None:
        discriminator = wire_schema()["$defs"][union]["discriminator"]

        assert discriminator["propertyName"] == "type"

    @pytest.mark.parametrize(
        ("line", "definition"),
        [
            pytest.param(encode_envelope(an_envelope()), ENVELOPE, id="envelope"),
            pytest.param(encode_frame(a_send()), REQUEST, id="send"),
            pytest.param(
                encode_frame(a_send(action=CustomKind("approve"))),
                REQUEST,
                id="custom-reply",
            ),
            pytest.param(
                encode_frame(a_send(action=Delegation(delegate_to="worker"))),
                REQUEST,
                id="delegate",
            ),
            pytest.param(encode_frame(a_wait(timeout=30.0)), REQUEST, id="wait"),
            pytest.param(encode_frame(a_wait()), REQUEST, id="wait-no-limit"),
            pytest.param(encode_frame(a_wait_reply()), REQUEST, id="wait-reply"),
            pytest.param(encode_frame(a_sent()), RESPONSE, id="sent"),
            pytest.param(encode_frame(a_delivery()), RESPONSE, id="delivery"),
            pytest.param(
                encode_frame(a_delivery(message=None)), RESPONSE, id="delivery-none"
            ),
            pytest.param(encode_frame(a_failure()), RESPONSE, id="failure"),
            pytest.param(
                encode_frame(a_failure(id=None)), RESPONSE, id="failure-null-id"
            ),
        ],
    )
    def test_wire_line_is_valid_against_its_definition(
        self, line: bytes, definition: str
    ) -> None:
        assert wire_validator(definition).is_valid(json.loads(line))

    @pytest.mark.parametrize(
        ("line", "definition"),
        [
            *missing_each_field(an_envelope(), ENVELOPE),
            *missing_each_field(a_send(), REQUEST),
            *missing_each_field(a_wait(), REQUEST),
            *missing_each_field(a_wait_reply(), REQUEST),
            *missing_each_field(a_sent(), RESPONSE),
            *missing_each_field(a_delivery(), RESPONSE),
            *missing_each_field(a_failure(), RESPONSE),
            *[
                pytest.param(b'{"zzz":1}', name, id=f"unrelated-{name}")
                for name in (ENVELOPE, REQUEST, RESPONSE)
            ],
        ],
    )
    def test_incomplete_or_unrelated_object_is_invalid(
        self, line: bytes, definition: str
    ) -> None:
        assert not wire_validator(definition).is_valid(json.loads(line))
