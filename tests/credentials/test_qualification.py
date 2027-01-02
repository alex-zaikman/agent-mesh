"""Check the independent qualification driver against fragmented loopback TLS."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from opentelemetry.proto.trace.v1.trace_pb2 import Span
from websockets.frames import OP_TEXT, Frame

from tachles.contract.relay import ANTHROPIC_HOST, OPENAI_HOST
from tachles.credentials.observations import SSE
from tachles.telemetry import names
from tests.toolkit.hub import certificate
from tests.toolkit.provider import chunked_events
from tests.toolkit.vm.live import check_response
from tests.toolkit.vm.reference import Reference
from tests.toolkit.vm.tap import TapLoop, tls_exchange

CLAUDE = chunked_events(
    b'data: {"type":"message_start","message":{"usage":{"input_tokens":2,"output_tokens":0}}}\n\n'
    b'data: {"type":"content_block_start","content_block":{"type":"tool_use","id":"abc"}}\n\n'
    b'data: {"type":"message_stop"}\n\n'
)
CODEX = b"HTTP/1.1 101 Switching Protocols\r\n\r\n" + Frame(
    OP_TEXT,
    b'{"type":"response.completed","response":{"usage":{"input_tokens":2,"output_tokens":0}}}',
).serialize(mask=False)


class TestQualification:
    @pytest.mark.parametrize(
        ("host", "wire", "lost"),
        [
            (ANTHROPIC_HOST, CLAUDE, False),
            (OPENAI_HOST, CODEX, False),
            (ANTHROPIC_HOST, CLAUDE[:-2], True),
            (ANTHROPIC_HOST, b"HTTP/1.1 404 Missing\r\n\r\n", True),
        ],
    )
    def test_tls_forwards_all_bytes_and_reports_loss(
        self, tmp_path: Path, host: str, wire: bytes, lost: bool
    ) -> None:
        loop = TapLoop(lambda _: Reference([], host))
        with asyncio.Runner(loop_factory=lambda: loop) as runner:
            received = runner.run(
                tls_exchange(*certificate(tmp_path), (wire[:4], wire[4:-4], wire[-4:]))
            )
        assert (received, loop.lost, loop.pending) == (wire, lost, 0)

    @pytest.mark.parametrize(
        "tail",
        [
            b"\x81\x03a",
            Frame(OP_TEXT, b'{"type":"response.created"}').serialize(mask=False),
        ],
    )
    def test_completed_response_cannot_hide_a_truncated_second_exchange(
        self, tail: bytes
    ) -> None:
        reference = Reference([], OPENAI_HOST)
        reference.read(CODEX + tail)
        with pytest.raises(AssertionError):
            reference.close()

    def test_exact_typed_projection_rejects_invented_cache_counts(self) -> None:
        results = []
        reference = Reference(results, ANTHROPIC_HOST)
        reference.read(CLAUDE)
        reference.close()
        event = Span.Event(name=names.RESPONSE)
        event.attributes.add(key=names.PROVIDER).value.string_value = ANTHROPIC_HOST
        event.attributes.add(key=names.TRANSPORT).value.string_value = SSE
        event.attributes.add(key=names.PARTIAL).value.bool_value = False
        for key, number in (
            (names.INPUT, 2),
            (names.OUTPUT, 0),
            (names.ORDINAL, 1),
            (names.TOOLS, 1),
            (f"{names.TOOLS}.tool_use", 1),
        ):
            event.attributes.add(key=key).value.int_value = number
        check_response(event, results[0])
        event.attributes.add(key=names.CACHED).value.int_value = 0
        with pytest.raises(AssertionError):
            check_response(event, results[0])
