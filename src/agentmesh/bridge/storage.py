"""Native shared-state client. Long-lived operations own independent sockets."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO
from uuid import UUID

from agentmesh.bridge.client import BridgeClient
from agentmesh.bridge.errors import BridgeError, BridgeProtocolError
from agentmesh.contract.files import (
    Arguments,
    Chunk,
    Handle,
    Key,
    Lease,
    Offset,
    Put,
    Reference,
    Result,
    Upload,
    pack,
    unpack,
)
from agentmesh.contract.storage import BLOCK_BYTES, MUTATIONS, Op, Status
from agentmesh.settings.wire import WireSettings


class StateError(BridgeError):
    def __init__(self, status: Status) -> None:
        self.status = status
        super().__init__(status.value)


@dataclass(frozen=True)
class Entry:
    value: bytes
    revision: int


def _entry(result: Result) -> Entry | None:
    if result.status == Status.MISSING:
        return None
    if result.data is None or not result.revision:
        raise BridgeProtocolError("missing state value")
    return Entry(unpack(result.data), int(result.revision))


def _measure(source: BinaryIO) -> tuple[int, str]:
    start = source.tell()
    digest = hashlib.sha256()
    while data := source.read(BLOCK_BYTES):
        digest.update(data)
    size = source.tell() - start
    source.seek(start)
    return size, digest.hexdigest()


class StateClient:
    """Use with a launch's private socket. Streams are scoped to this client."""

    def __init__(self, path: Path, settings: WireSettings | None = None) -> None:
        self.path = path
        self.settings = settings or WireSettings()
        self._closed = False
        self.sessions: dict[UUID, BridgeClient] = {}
        self.busy: set[UUID] = set()

    async def close(self) -> None:
        self._closed = True
        clients = list(self.sessions.values())
        self.sessions.clear()
        await asyncio.gather(*(c.close() for c in clients))

    async def invoke(self, op: Op, args: Arguments) -> Result:
        if self._closed:
            raise StateError(Status.UNAVAILABLE)
        for expired in [
            h for h, c in self.sessions.items() if c.closed and h not in self.busy
        ]:
            self.sessions.pop(expired)
        if isinstance(args, Handle):
            if args.handle in self.busy:
                raise StateError(Status.FULL)
            client = self.sessions.get(args.handle)
            if client is None:
                raise StateError(Status.DENIED)
            self.busy.add(args.handle)
        else:
            client = await BridgeClient.open(self.path, settings=self.settings)
        keep = False
        try:
            try:
                result = await client.state_request(op, args)
            except BridgeError as exc:
                raise StateError(
                    Status.UNKNOWN if op in MUTATIONS else Status.UNAVAILABLE
                ) from exc
            if (
                result.status not in (Status.OK, Status.IDLE, Status.MISSING)
                or result.status == Status.MISSING
                and op not in (Op.GET, Op.OPEN)
            ):
                raise StateError(result.status)
            if op in (Op.OPEN, Op.DOWNLOAD, Op.UPLOAD):
                if (
                    self._closed
                    or result.handle is None
                    or result.handle in self.sessions
                ):
                    raise BridgeProtocolError("invalid state handle")
                self.sessions[result.handle] = client
                keep = True
            elif op in (Op.NEXT, Op.WRITE, Op.READ):
                keep = True
            return result
        finally:
            if isinstance(args, Handle):
                self.busy.discard(args.handle)
                if not keep:
                    self.sessions.pop(args.handle, None)
            if not keep:
                await client.close()

    async def get(self, bucket: str, key: str) -> Entry | None:
        return _entry(await self.invoke(Op.GET, Key(bucket=bucket, key=key)))

    async def put(
        self, bucket: str, key: str, value: bytes, *, expected: int | None = None
    ) -> int:
        result = await self.invoke(
            Op.PUT,
            Put(
                bucket=bucket,
                key=key,
                data=pack(value),
                expected=None if expected is None else str(expected),
            ),
        )
        if not result.revision:
            raise BridgeProtocolError("missing revision")
        return int(result.revision)

    async def acquire(self, bucket: str, key: str) -> Lease:
        result = await self.invoke(Op.ACQUIRE, Key(bucket=bucket, key=key))
        if not result.acquisition or not result.revision:
            raise BridgeProtocolError("missing lease")
        return Lease(
            bucket=bucket,
            key=key,
            acquisition=result.acquisition,
            revision=result.revision,
        )

    async def renew(self, lease: Lease) -> Lease:
        result = await self.invoke(Op.RENEW, lease)
        if result.acquisition != lease.acquisition or not result.revision:
            raise BridgeProtocolError("invalid renewal")
        return lease.model_copy(update={"revision": result.revision})

    async def release(self, lease: Lease) -> None:
        await self.invoke(Op.RELEASE, lease)

    @asynccontextmanager
    async def _open(
        self, op: Op, args: Arguments
    ) -> AsyncGenerator[tuple[UUID, Result]]:
        result = await self.invoke(op, args)
        assert result.handle
        try:
            yield result.handle, result
        finally:
            if result.handle in self.sessions:
                await self.invoke(
                    Op.CLOSE if op == Op.OPEN else Op.ABORT,
                    Handle(handle=result.handle),
                )

    async def watch(self, bucket: str, key: str) -> AsyncGenerator[Entry | None]:
        async with self._open(Op.OPEN, Key(bucket=bucket, key=key)) as (handle, result):
            yield _entry(result)
            while True:
                result = await self.invoke(Op.NEXT, Handle(handle=handle))
                if result.status != Status.IDLE:
                    yield _entry(result)

    async def upload(self, bucket: str, source: BinaryIO) -> Reference:
        """Upload from the current position of a seekable binary file."""
        size, digest = await asyncio.to_thread(_measure, source)
        spec = Upload(bucket=bucket, size=size, digest=digest)
        async with self._open(Op.UPLOAD, spec) as (handle, _):
            offset = 0
            while data := await asyncio.to_thread(source.read, BLOCK_BYTES):
                ack = await self.invoke(
                    Op.WRITE, Chunk(handle=handle, offset=offset, data=pack(data))
                )
                offset += len(data)
                if ack.offset != offset:
                    raise BridgeProtocolError("wrong upload offset")
            result = await self.invoke(Op.COMMIT, Offset(handle=handle, offset=offset))
            ref = result.reference
            if ref is None or (ref.size, ref.digest, ref.bucket) != (
                size,
                spec.digest,
                bucket,
            ):
                raise StateError(Status.UNKNOWN)
            return ref

    async def download(self, ref: Reference, target: BinaryIO) -> None:
        """Write a verified stream. Discard partial output if the call fails."""
        async with self._open(Op.DOWNLOAD, ref) as (handle, _):
            offset = 0
            digest = hashlib.sha256()
            while offset < ref.size:
                result = await self.invoke(
                    Op.READ, Offset(handle=handle, offset=offset)
                )
                data = unpack(result.data or "")
                offset += len(data)
                if not data or offset > ref.size or result.offset != offset:
                    raise BridgeProtocolError("wrong download offset")
                digest.update(data)
                if await asyncio.to_thread(target.write, data) != len(data):
                    raise OSError("incomplete write")
            if digest.hexdigest() != ref.digest:
                raise StateError(Status.INTEGRITY)
            await self.invoke(Op.FINISH, Offset(handle=handle, offset=offset))
