"""Mirror provider TLS reads in the isolated qualification loop only."""

from __future__ import annotations

import asyncio
import ssl
from pathlib import Path

from tachles.broker.server import HOST
from tests.toolkit.ports import ANY_FREE_PORT


class TapLoop(asyncio.SelectorEventLoop):
    def __init__(self, observe):
        super().__init__()
        self.observe = observe
        self.lost = False
        self.pending = 0

    async def create_connection(
        self, protocol_factory, host=None, port=None, **options
    ):
        observer = self.observe(host) if options.get("ssl") else None
        if observer is None:
            return await super().create_connection(
                protocol_factory, host, port, **options
            )
        loop = self

        class Mirror(asyncio.Protocol):
            def __init__(self):
                self.inner = protocol_factory()
                loop.pending += 1

            def connection_made(self, transport):
                self.inner.connection_made(transport)

            def data_received(self, data):
                self.inner.data_received(data)
                try:
                    observer.read(data)
                except Exception:  # noqa: BLE001 - observation must never interrupt forwarding
                    loop.lost = True

            def eof_received(self):
                return self.inner.eof_received()

            def connection_lost(self, error):
                self.inner.connection_lost(error)
                loop.pending -= 1
                if error is not None:
                    loop.lost = True
                try:
                    observer.close()
                except Exception:  # noqa: BLE001 - keep failure isolated from the socket
                    loop.lost = True

            def pause_writing(self):
                self.inner.pause_writing()

            def resume_writing(self):
                self.inner.resume_writing()

        transport, mirror = await super().create_connection(
            Mirror, host, port, **options
        )
        return transport, mirror.inner


async def tls_exchange(cert: Path, key: Path, chunks: tuple[bytes, ...]) -> bytes:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    client = ssl.create_default_context(cafile=str(cert))
    accepted = asyncio.get_running_loop().create_future()
    async with await asyncio.start_server(
        lambda _, writer: accepted.set_result(writer), HOST, ANY_FREE_PORT, ssl=context
    ) as server:
        port = server.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection(HOST, port, ssl=client)
        peer = await accepted
        try:
            received = bytearray()
            for chunk in chunks:
                peer.write(chunk)
                received.extend(await reader.readexactly(len(chunk)))
            return bytes(received)
        finally:
            peer.close()
            writer.close()
            await asyncio.gather(peer.wait_closed(), writer.wait_closed())
