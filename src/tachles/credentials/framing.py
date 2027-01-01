"""Passively frame upstream bytes. Only the proxy owns the connection."""

from __future__ import annotations

import json
import re
import zlib
from collections.abc import Callable, Mapping

from tachles.contract.relay import CHUNK_SIZE, OPENAI_HOST
from tachles.credentials.observations import (
    JSON,
    MAX_MESSAGE,
    MAX_STREAMS,
    SSE,
    WEBSOCKET,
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
        self.flags[names.ADMITTED] = True
        self.path = request.partition(" ")[2].partition(" ")[0].partition("?")[0]
        self.offer = headers.get("sec-websocket-extensions", "")
        self.decoder: Decoder | None = None
        self.started = False

    def begin(self, status_line: str, fields: dict[str, str]) -> None:
        try:
            status = int(status_line.split()[1])
            if not 100 <= status <= 599:
                raise ValueError
            self.started = True
            if status >= 400:
                self.flags[names.REJECTED] = True
                self.flags.setdefault(names.HTTP_STATUS, status)
                return
            if 200 <= status < 300:
                self.flags[names.SUCCESS] = True
            elif status != 101:
                self.owner.gap(self.host)
                return
            if self.path != (
                "/v1/responses" if self.host == OPENAI_HOST else "/v1/messages"
            ):
                return
            if (
                self.owner.streams >= MAX_STREAMS
                or self.owner.remaining <= 0
                or self.owner.records <= 0
            ):
                raise ValueError
            self.decoder = Decoder(
                self.owner, self.host, fields, self.offer, status == 101
            )
            self.owner.streams += 1
        except Exception:  # noqa: BLE001 - observation must never interrupt forwarding
            self.owner.gap(self.host)

    def feed(self, data: bytes | memoryview) -> None:
        if self.decoder is None:
            return
        try:
            for i in range(0, len(data), CHUNK_SIZE):
                self.decoder.feed(bytes(data[i : i + CHUNK_SIZE]))
        except Exception:  # noqa: BLE001 - observation must never interrupt forwarding
            self.owner.gap(self.host)
            if self.decoder.events.active is not None:
                self.decoder.events.active.partial = True
            self.release(self.decoder)

    def release(self, decoder: Decoder) -> None:
        decoder.socket = None
        self.owner.streams -= 1
        self.decoder = None

    def close(self) -> None:
        if not self.started:
            self.owner.gap(self.host)
        if self.decoder is not None:
            try:
                self.decoder.finish()
            except Exception:  # noqa: BLE001 - observation must never interrupt forwarding
                self.owner.gap(self.host)
            self.release(self.decoder)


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
            WEBSOCKET
            if upgrade
            else {"text/event-stream": SSE, "application/json": JSON}[content]
        )
        self.events = Events(owner, host, transport)
        self.buffer = bytearray()
        self.inflate = None
        self.pending = False
        self.socket: Callable[[bytes], None] | None = None
        if upgrade:
            from tachles.credentials.websocket import websocket  # noqa: PLC0415 - otel extra

            self.socket = websocket(
                self, offer, fields.get("sec-websocket-extensions", "")
            )
        elif (
            encoding := fields.get("content-encoding", "identity").lower()
        ) != "identity":
            self.inflate = zlib.decompressobj({"gzip": 31, "deflate": 15}[encoding])

    def charge(self, count: int) -> None:
        owner = self.events.owner
        if count > owner.remaining:
            owner.remaining = 0
            raise ValueError("observation byte budget")
        owner.remaining -= count

    def feed(self, data: bytes) -> None:
        if self.socket:
            self.socket(data)
        elif self.inflate:
            while data:
                block = self.inflate.decompress(
                    data, min(CHUNK_SIZE, self.events.owner.remaining + 1)
                )
                self.decoded(block)
                if self.inflate.unused_data:
                    raise ValueError("unexpected compressed data")
                data = self.inflate.unconsumed_tail
        else:
            self.decoded(data)

    def decoded(self, data: bytes) -> None:
        self.charge(len(data))
        previous = len(self.buffer)
        self.buffer.extend(data)
        if self.events.transport == SSE:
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

    def record(self) -> None:
        if not self.events.owner.records:
            raise ValueError("observation record budget")
        self.events.owner.records -= 1

    def message(self, data: bytes) -> None:
        if self.events.transport != WEBSOCKET:
            self.record()
        if len(data) > MAX_MESSAGE:
            raise ValueError("message limit")
        if data != b"[DONE]":
            self.events.accept(json.loads(data))

    def finish(self) -> None:
        if self.inflate and not self.inflate.eof:
            raise ValueError("truncated response")
        if self.events.transport == JSON:
            self.message(bytes(self.buffer))
        elif self.pending or self.buffer.strip():
            raise ValueError("partial message")
        if not self.events.seen or self.events.active is not None:
            self.events.owner.gap(self.events.host)
