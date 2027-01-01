"""Decode server frames when the optional telemetry dependencies are installed."""

from __future__ import annotations

from collections.abc import Callable, Generator
from typing import TYPE_CHECKING

from websockets import frames
from websockets.exceptions import PayloadTooBig
from websockets.extensions.permessage_deflate import ClientPerMessageDeflateFactory
from websockets.headers import parse_extension
from websockets.streams import StreamReader

from tachles.credentials.observations import MAX_MESSAGE

if TYPE_CHECKING:
    from tachles.credentials.framing import Decoder


def websocket(decoder: Decoder, offer: str, selected: str) -> Callable[[bytes], None]:
    # The optional decoder never sends frames, logs wire data or owns the socket.
    reader = StreamReader()
    owner = decoder.events.owner
    limit = 0
    extensions = []
    if selected:
        [(name, params)] = parse_extension(selected)
        factory = ClientPerMessageDeflateFactory()
        if name != factory.name or name not in dict(parse_extension(offer)):
            raise ValueError("unknown extension")
        extensions.append(factory.process_response_params(params, []))

    def consume() -> Generator[None]:
        nonlocal limit
        fragmented = False
        while True:
            while not reader.buffer:
                yield
            decoder.record()
            decoder.pending = True
            limit = min(MAX_MESSAGE, owner.remaining + 1)
            try:
                frame = yield from frames.Frame.parse(
                    reader.read_exact,
                    mask=False,
                    max_size=limit,
                    extensions=extensions,
                )
            except PayloadTooBig:
                # The extension discards the inflated size on overflow.
                owner.remaining = 0
                raise
            decoder.pending = False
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
        # Frame.parse captures max_size before yielding for the payload.
        if decoder.pending and extensions and limit > owner.remaining + 1:
            raise ValueError("shared inflation budget changed")
        reader.feed_data(data)
        next(stream)

    return feed
