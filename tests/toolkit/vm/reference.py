"""Independent projection of stock Codex WS and Claude HTTP responses for live checks."""

from __future__ import annotations

import json
import logging
import zlib
from collections import Counter
from collections.abc import Callable, Iterator
from typing import Any

import h11
from websockets.extensions.permessage_deflate import PerMessageDeflate
from websockets.frames import OP_CLOSE, OP_CONT, OP_TEXT, Frame
from websockets.protocol import Protocol, Side

from tachles.credentials.observations import (
    CALLS,
    MAX_BYTES,
    MAX_MESSAGE,
    SSE,
    WEBSOCKET,
)
from tachles.telemetry import names

type Stream = Callable[[bytes], Iterator[bytes]]


class Reference:
    def __init__(self, results: list[dict], host: str) -> None:
        self.host = host
        self.complete = False
        self.ended = False
        self.results = results
        self.header = bytearray()
        self.buffer = bytearray()
        self.calls = {}
        self.usage = {}
        self.stream = None
        self.remaining = MAX_BYTES

    def close(self) -> None:
        assert self.stream is not None
        if self.transport == WEBSOCKET or not self.ended:
            assert not list(self.stream(b""))
        assert self.complete and not self.buffer

    def read(self, data: bytes) -> None:
        if self.stream is None:
            self.header.extend(data)
            assert len(self.header) <= MAX_MESSAGE
            if b"\r\n\r\n" not in self.header:
                return
            header, data = bytes(self.header).split(b"\r\n\r\n", 1)
            self.header.clear()
            if header.startswith(b"HTTP/1.1 101 "):
                self.transport = WEBSOCKET
                self.stream = self.socket(header.lower())
            else:
                self.transport = SSE
                self.stream = self.http(header)
        if not data:
            return
        assert not self.ended
        for message in self.stream(data):
            self.project(json.loads(message))

    def socket(self, header: bytes) -> Stream:
        log = logging.Logger(__name__)  # noqa: LOG001 - never disable a shared logger
        log.disabled = True
        protocol = Protocol(Side.CLIENT, logger=log, max_size=MAX_MESSAGE)
        if b"permessage-deflate" in header:
            protocol.extensions = [
                PerMessageDeflate(
                    b"server_no_context_takeover" in header, False, 15, 15
                )
            ]

        def receive(data: bytes) -> Iterator[bytes]:
            if not data:
                # A guest can drop TLS without a close frame. Probe the decoder
                # locally to distinguish a frame boundary from a truncated frame.
                if protocol.close_rcvd is None:
                    close = Frame(OP_CLOSE, b"")
                    protocol.receive_data(close.serialize(mask=False))
                    assert protocol.events_received() == [close]
                protocol.receive_eof()
                assert protocol.parser_exc is None
                return
            protocol.receive_data(data)
            protocol.data_to_send()
            assert protocol.parser_exc is None
            for frame in protocol.events_received():
                if frame.opcode in (OP_TEXT, OP_CONT):
                    self.remaining -= len(frame.data)
                    assert self.remaining >= 0
                    self.buffer.extend(frame.data)
                    if frame.fin:
                        yield bytes(self.buffer)
                        self.buffer.clear()

        return receive

    def http(self, header: bytes) -> Stream:
        connection = h11.Connection(h11.CLIENT)
        connection.receive_data(header + b"\r\n\r\n")
        response = connection.next_event()
        assert response.status_code == 200
        fields = dict(response.headers)
        assert b"text/event-stream" in fields[b"content-type"]
        assert fields.get(b"content-encoding", b"identity") in (b"identity", b"gzip")
        inflate = (
            zlib.decompressobj(31)
            if fields.get(b"content-encoding") == b"gzip"
            else None
        )

        def receive(data: bytes) -> Iterator[bytes]:
            connection.receive_data(data)
            while isinstance(event := connection.next_event(), h11.Data):
                block = (
                    inflate.decompress(event.data, self.remaining + 1)
                    if inflate
                    else event.data
                )
                self.remaining -= len(block)
                assert self.remaining >= 0
                self.buffer.extend(block)
                while b"\n" in self.buffer:
                    line, _, self.buffer = self.buffer.partition(b"\n")
                    if line.startswith(b"data:"):
                        yield line[5:]
            if isinstance(event, h11.EndOfMessage):
                assert not connection.trailing_data[0]
                assert not inflate or (inflate.eof and not inflate.unused_data)
                self.ended = True
            else:
                assert event is h11.NEED_DATA and data

        return receive

    def tool(self, item: dict[str, Any]) -> None:
        kind = item["type"]
        if kind in CALLS:
            self.calls[item.get("call_id") or item["id"]] = kind

    def project(self, event: dict[str, Any]) -> None:
        kind = event["type"]
        if kind in ("message_start", "response.created"):
            self.complete = False
            self.usage = event.get("message", {}).get("usage", {})
        elif kind == "message_delta":
            self.usage.update(event.get("usage", {}))
        elif kind in ("response.output_item.done", "content_block_start"):
            self.tool(event.get("item", event.get("content_block")))
        elif kind in ("message_stop", "response.completed"):
            response = event.get("response", {})
            for item in response.get("output", []):
                self.tool(item)
            usage = response.get("usage", self.usage)
            values = {
                names.INPUT: usage["input_tokens"],
                names.OUTPUT: usage["output_tokens"],
                names.TOOLS: len(self.calls),
                **{
                    f"{names.TOOLS}.{k}": n
                    for k, n in Counter(self.calls.values()).items()
                },
                names.CACHED: usage.get("input_tokens_details", {}).get(
                    "cached_tokens", usage.get("cache_read_input_tokens")
                ),
                names.CACHE_WRITE: usage.get("cache_creation_input_tokens"),
            }
            assert all(type(v) is int or v is None for v in values.values())
            self.results.append(
                {
                    names.ORDINAL: len(self.results) + 1,
                    names.PROVIDER: self.host,
                    names.TRANSPORT: self.transport,
                    names.PARTIAL: False,
                    **{k: v for k, v in values.items() if v is not None},
                }
            )
            self.complete = True
            self.calls.clear()
            self.usage = {}
