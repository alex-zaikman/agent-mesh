"""Mirror provider TLS reads in the isolated qualification loop only."""

import asyncio


class TapLoop(asyncio.SelectorEventLoop):
    def __init__(self, observe):
        super().__init__()
        self.observe = observe
        self.lost = False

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

            def connection_made(self, transport):
                self.inner.connection_made(transport)

            def data_received(self, data):
                self.inner.data_received(data)
                try:
                    observer(data)
                except Exception:  # noqa: BLE001 - observation must never interrupt forwarding
                    loop.lost = True

            def eof_received(self):
                return self.inner.eof_received()

            def connection_lost(self, error):
                self.inner.connection_lost(error)

            def pause_writing(self):
                self.inner.pause_writing()

            def resume_writing(self):
                self.inner.resume_writing()

        transport, mirror = await super().create_connection(
            Mirror, host, port, **options
        )
        return transport, mirror.inner
