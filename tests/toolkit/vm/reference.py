"""Independent projection of stock Codex WS and Claude HTTP responses for live checks."""

import json
import logging
import zlib

import h11
from websockets.extensions.permessage_deflate import PerMessageDeflate
from websockets.frames import OP_CONT, OP_TEXT
from websockets.protocol import Protocol, Side

from tachles.credentials.observations import MAX_BYTES, MAX_MESSAGE
from tachles.telemetry import names


class Reference:
    def __init__(self, results):
        self.results = results
        self.header = bytearray()
        self.buffer = bytearray()
        self.calls = set()
        self.usage = {}
        self.stream = None
        self.remaining = MAX_BYTES

    def read(self, data):
        if self.stream is None:
            self.header.extend(data)
            assert len(self.header) <= MAX_MESSAGE
            if b"\r\n\r\n" not in self.header:
                return
            header, data = bytes(self.header).split(b"\r\n\r\n", 1)
            self.header.clear()
            if header.startswith(b"HTTP/1.1 101 "):
                self.stream = self.socket(header.lower())
            else:
                self.stream = self.http(header)
        for message in self.stream(data):
            self.project(json.loads(message))

    def socket(self, header):
        log = logging.getLogger(__name__)
        log.disabled = True
        protocol = Protocol(Side.CLIENT, logger=log, max_size=MAX_MESSAGE)
        if b"permessage-deflate" in header:
            protocol.extensions = [
                PerMessageDeflate(
                    b"server_no_context_takeover" in header, False, 15, 15
                )
            ]

        def receive(data):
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

    def http(self, header):
        connection = h11.Connection(h11.CLIENT)
        connection.receive_data(header + b"\r\n\r\n")
        response = connection.next_event()
        assert response.status_code == 200
        fields = dict(response.headers)
        assert b"text/event-stream" in fields[b"content-type"]
        inflate = (
            zlib.decompressobj(31)
            if fields.get(b"content-encoding") == b"gzip"
            else None
        )

        def receive(data):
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

        return receive

    def project(self, event):
        kind = event["type"]
        if kind == "message_start":
            self.usage = event["message"]["usage"]
        elif kind == "message_delta":
            self.usage.update(event.get("usage", {}))
        elif kind in ("response.output_item.done", "content_block_start"):
            item = event.get("item", event.get("content_block"))
            if item["type"] in (
                "function_call",
                "custom_tool_call",
                "tool_use",
                "server_tool_use",
            ):
                self.calls.add(item.get("call_id") or item["id"])
        elif kind in ("message_stop", "response.completed"):
            usage = event["response"]["usage"] if "response" in event else self.usage
            values = {
                names.INPUT: usage["input_tokens"],
                names.OUTPUT: usage["output_tokens"],
                names.TOOLS: len(self.calls),
                names.CACHED: usage.get("input_tokens_details", {}).get(
                    "cached_tokens", usage.get("cache_read_input_tokens")
                ),
                names.CACHE_WRITE: usage.get("cache_creation_input_tokens"),
            }
            assert all(type(v) is int or v is None for v in values.values())
            self.results.append({k: v for k, v in values.items() if v is not None})
            self.calls.clear()
            self.usage = {}
