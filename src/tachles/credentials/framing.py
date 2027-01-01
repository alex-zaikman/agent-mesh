"""Passively frame upstream bytes. Only the proxy owns the connection."""

from __future__ import annotations

import json
import re
import zlib
from collections.abc import Callable, Generator, Mapping
from importlib import import_module

from tachles.contract.relay import CHUNK_SIZE, OPENAI_HOST
from tachles.credentials.observations import (
    MAX_MESSAGE,
    MAX_STREAMS,
    Events,
    Observations,
)
from tachles.telemetry import names

_END = re.compile(rb"(?:\r\n|\r(?!\n)|(?<!\r)\n){2}")


class Exchange:
    def __init__(
        self, owner: Observations, host: str, request: str, headers: Mapping[str, str]
    ):
        self.owner = owner
        self.host = host
        self.flags = owner.contacts.setdefault(host, {})
        self.flags["admitted"] = True
        self.path = request.partition(" ")[2].partition(" ")[0].partition("?")[0]
        self.offer = headers.get("sec-websocket-extensions", "")
        self.decoder: Decoder | None = None

    def begin(self, status_line: str, fields: dict[str, str]) -> None:
        try:
            status = int(status_line.split()[1])
            if not 100 <= status <= 599:
                raise ValueError
            if status >= 400:
                self.flags.setdefault(names.HTTP_STATUS, status)
                return
            if 200 <= status < 300:
                self.flags["success"] = True
            elif status != 101:
                self.owner.partial = True
                return
            if self.path != (
                "/v1/responses" if self.host == OPENAI_HOST else "/v1/messages"
            ):
                return
            if self.owner.streams >= MAX_STREAMS or self.owner.remaining <= 0:
                raise ValueError
            self.decoder = Decoder(
                self.owner, self.host, fields, self.offer, status == 101
            )
            self.owner.streams += 1
        except Exception:  # noqa: BLE001 - observation must never interrupt forwarding
            self.owner.partial = True

    def feed(self, data: bytes | memoryview) -> None:
        if self.decoder is None:
            return
        try:
            for i in range(0, len(data), CHUNK_SIZE):
                self.decoder.feed(bytes(data[i : i + CHUNK_SIZE]))
        except Exception:  # noqa: BLE001 - observation must never interrupt forwarding
            self.owner.partial = True
            if self.decoder.events.active is not None:
                self.decoder.events.active.partial = True
            self.owner.streams -= 1
            self.decoder = None

    def close(self) -> None:
        if self.decoder is not None:
            self.owner.streams -= 1
            try:
                self.decoder.finish()
            except Exception:  # noqa: BLE001 - observation must never interrupt forwarding
                self.owner.partial = True
            self.decoder = None


class Decoder:
    def __init__(
        self,
        owner: Observations,
        host: str,
        fields: dict[str, str],
        offer: str,
        upgrade: bool,
    ):
        content = fields.get("content-type", "").partition(";")[0].strip().lower()
        transport = (
            "websocket"
            if upgrade
            else {"text/event-stream": "sse", "application/json": "json"}[content]
        )
        self.events = Events(owner, host, transport)
        self.buffer = bytearray()
        self.inflate = None
        self.socket: Callable[[bytes], None] | None = None
        if upgrade:
            self.socket = websocket(
                self, offer, fields.get("sec-websocket-extensions", "")
            )
        elif (
            encoding := fields.get("content-encoding", "identity").lower()
        ) != "identity":
            self.inflate = zlib.decompressobj({"gzip": 31, "deflate": 15}[encoding])

    def charge(self, count: int) -> None:
        self.events.owner.remaining -= count
        if self.events.owner.remaining < 0:
            raise ValueError("observation byte budget")

    def feed(self, data: bytes) -> None:
        if self.socket:
            self.socket(data)
            return
        if self.inflate:
            data = self.inflate.decompress(
                data, min(MAX_MESSAGE, self.events.owner.remaining) + 1
            )
            if self.inflate.unconsumed_tail or self.inflate.unused_data:
                raise ValueError("compressed response limit")
        self.charge(len(data))
        previous = len(self.buffer)
        self.buffer.extend(data)
        if self.events.transport == "sse":
            # Revisit only a possible split CRLF delimiter, not the entire event.
            self.dispatch(max(0, previous - 3))
        if len(self.buffer) > MAX_MESSAGE:
            raise ValueError("response limit")

    def dispatch(self, offset: int) -> None:
        start = 0
        for end in _END.finditer(self.buffer, offset):
            if end.start() - start > MAX_MESSAGE:
                raise ValueError("event limit")
            block = self.buffer[start : end.start()]
            start = end.end()
            lines = [
                line[5:].removeprefix(b" ")
                for line in block.splitlines()
                if line.startswith(b"data:")
            ]
            if lines:
                self.message(b"\n".join(lines))
        del self.buffer[:start]

    def message(self, data: bytes) -> None:
        self.events.owner.records -= 1
        if self.events.owner.records < 0 or len(data) > MAX_MESSAGE:
            raise ValueError("observation record budget")
        if data != b"[DONE]":
            self.events.accept(json.loads(data))

    def finish(self) -> None:
        if self.inflate and not self.inflate.eof:
            raise ValueError("truncated response")
        if self.events.transport == "json":
            self.message(bytes(self.buffer))
        elif self.buffer.strip():
            raise ValueError("partial message")
        if not self.events.seen:
            self.events.owner.partial = True


def websocket(decoder: Decoder, offer: str, selected: str) -> Callable[[bytes], None]:
    # The optional decoder never sends frames, logs wire data or owns the socket.
    frames = import_module("websockets.frames")
    reader = import_module("websockets.streams").StreamReader()
    extensions = []
    if selected:
        parse = import_module("websockets.headers").parse_extension
        [(name, params)] = parse(selected)
        if name != "permessage-deflate" or name not in dict(parse(offer)):
            raise ValueError("unknown extension")
        factory = import_module(
            "websockets.extensions.permessage_deflate"
        ).ClientPerMessageDeflateFactory()
        extensions.append(factory.process_response_params(params, []))

    def consume() -> Generator[None]:
        fragmented = False
        while True:
            frame = yield from frames.Frame.parse(
                reader.read_exact,
                mask=False,
                max_size=MAX_MESSAGE,
                extensions=extensions,
            )
            decoder.charge(len(frame.data))
            if frame.opcode in frames.CTRL_OPCODES:
                continue
            if frame.opcode != (frames.OP_CONT if fragmented else frames.OP_TEXT):
                raise ValueError("unexpected frame")
            decoder.buffer.extend(frame.data)
            if len(decoder.buffer) > MAX_MESSAGE:
                raise ValueError("message limit")
            fragmented = not frame.fin
            if frame.fin:
                decoder.message(bytes(decoder.buffer))
                decoder.buffer.clear()

    stream = consume()

    def feed(data: bytes) -> None:
        reader.feed_data(data)
        next(stream)

    return feed
