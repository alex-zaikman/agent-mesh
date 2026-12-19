"""Native shared-state client. Long-lived operations own independent sockets."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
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
from agentmesh.proc.tasks import run_blocking
from agentmesh.settings.wire import WireSettings


class StateError(BridgeError):
    def __init__(self, status: Status) -> None:
        self.status = status
        super().__init__(status.value)


@dataclass(frozen=True)
class Entry:
    value: bytes
    revision: int


def _required[T](value: T | None, field: str) -> T:
    if value is None:
        raise BridgeProtocolError(f"missing {field}")
    return value


def _revision(result: Result) -> str:
    return _required(result.revision, "revision")


def _acquisition(result: Result) -> UUID:
    return _required(result.acquisition, "acquisition")


def _value(result: Result) -> str:
    return _required(result.data, "state value")


def _entry(result: Result) -> Entry | None:
    if result.status == Status.MISSING:
        return None
    return Entry(unpack(_value(result)), int(_revision(result)))


def _measure(source: BinaryIO) -> tuple[int, str]:
    start = source.tell()
    digest = hashlib.sha256()
    while data := source.read(BLOCK_BYTES):
        digest.update(data)
    size = source.tell() - start
    source.seek(start)
    return size, digest.hexdigest()


@dataclass
class _Session:
    client: BridgeClient
    opening: Arguments

    async def request(self, op: Op, args: Arguments) -> Result:
        try:
            result = await self.client.state_request(op, args)
            self._validate(op, args, result)
        except StateError:
            raise
        except BridgeError as exc:
            status = Status.UNKNOWN if op in MUTATIONS else Status.UNAVAILABLE
            raise StateError(status) from exc
        return result

    def _validate(self, op: Op, args: Arguments, result: Result) -> None:
        if result.status == Status.MISSING and op in (Op.GET, Op.OPEN):
            return
        if result.status == Status.IDLE and op == Op.NEXT:
            return
        if result.status == Status.IDLE:
            raise BridgeProtocolError("unexpected idle reply")
        if result.status != Status.OK:
            raise StateError(result.status)
        if isinstance(args, Offset):
            self._check_transfer(op, args, result)
        elif op in (Op.UPLOAD, Op.DOWNLOAD) and result.offset != 0:
            raise BridgeProtocolError("invalid initial offset")
        else:
            _check_key(op, args, result)

    def _check_transfer(self, op: Op, args: Offset, result: Result) -> None:
        expected = args.offset
        if isinstance(args, Chunk):
            expected += len(unpack(args.data))
        elif op == Op.READ:
            if result.data is None:
                raise BridgeProtocolError("missing download block")
            expected += len(unpack(result.data))
        if result.offset != expected:
            raise BridgeProtocolError("wrong transfer offset")
        if op == Op.COMMIT:
            ref = result.reference
            if (
                ref is None
                or Upload(bucket=ref.bucket, size=ref.size, digest=ref.digest)
                != self.opening
                or ref.size != expected
            ):
                raise BridgeProtocolError("wrong upload receipt")


def _check_key(op: Op, args: Arguments, result: Result) -> None:
    if op in (Op.GET, Op.OPEN, Op.NEXT):
        _value(result)
    if op in (Op.GET, Op.OPEN, Op.NEXT, Op.PUT, Op.ACQUIRE, Op.RENEW):
        _revision(result)
    if op == Op.ACQUIRE:
        _acquisition(result)
    if (
        op == Op.RENEW
        and isinstance(args, Lease)
        and (
            result.acquisition != args.acquisition
            or int(_revision(result)) <= int(args.revision)
        )
    ):
        raise BridgeProtocolError("invalid renewal")


class StateClient:
    """Use with a launch's private socket. Streams are scoped to this client."""

    def __init__(self, path: Path, settings: WireSettings | None = None) -> None:
        self.path = path
        self.settings = settings or WireSettings()
        self._closed = False
        self.sessions: dict[UUID, _Session] = {}
        self.busy: set[UUID] = set()

    async def close(self) -> None:
        self._closed = True
        clients = list(self.sessions.values())
        self.sessions.clear()
        await asyncio.gather(*(c.client.close() for c in clients))

    async def invoke(self, op: Op, args: Arguments) -> Result:
        session = await self._checkout(args)
        keep = False
        try:
            result = await session.request(op, args)
            keep = self._retain(session, op, result)
            return result
        finally:
            if isinstance(args, Handle):
                self.busy.discard(args.handle)
            if not keep:
                if isinstance(args, Handle):
                    self.sessions.pop(args.handle, None)
                await session.client.close()

    async def _checkout(self, args: Arguments) -> _Session:
        if self._closed:
            raise StateError(Status.UNAVAILABLE)
        for handle, session in list(self.sessions.items()):
            if session.client.closed and handle not in self.busy:
                del self.sessions[handle]
        if not isinstance(args, Handle):
            return await self._connect(args)
        if args.handle in self.busy:
            raise StateError(Status.FULL)
        session = self.sessions.get(args.handle)
        if session is None:
            raise StateError(Status.DENIED)
        self.busy.add(args.handle)
        return session

    async def _connect(self, args: Arguments) -> _Session:
        try:
            client = await BridgeClient.open(self.path, settings=self.settings)
        except BridgeError as exc:
            raise StateError(Status.UNAVAILABLE) from exc
        return _Session(client, args)

    def _retain(self, session: _Session, op: Op, result: Result) -> bool:
        if op not in (Op.OPEN, Op.DOWNLOAD, Op.UPLOAD):
            return op in (Op.NEXT, Op.WRITE, Op.READ)
        handle = _required(result.handle, "state handle")
        if self._closed or handle in self.sessions:
            raise BridgeProtocolError("invalid state handle")
        self.sessions[handle] = session
        return True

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
        return int(_revision(result))

    async def acquire(self, bucket: str, key: str) -> Lease:
        result = await self.invoke(Op.ACQUIRE, Key(bucket=bucket, key=key))
        return Lease(
            bucket=bucket,
            key=key,
            acquisition=_acquisition(result),
            revision=_revision(result),
        )

    async def renew(self, lease: Lease) -> Lease:
        result = await self.invoke(Op.RENEW, lease)
        return lease.model_copy(update={"revision": _revision(result)})

    async def release(self, lease: Lease) -> None:
        await self.invoke(Op.RELEASE, lease)

    @asynccontextmanager
    async def _open(
        self, op: Op, args: Arguments
    ) -> AsyncGenerator[tuple[UUID, Result]]:
        result = await self.invoke(op, args)
        handle = _required(result.handle, "state handle")
        try:
            yield handle, result
        finally:
            # Idle expiry or disconnect may have already released the handle.
            with suppress(BridgeError):
                await self._discard(op, handle)

    async def _discard(self, op: Op, handle: UUID) -> None:
        if handle in self.sessions:
            await self.invoke(
                Op.CLOSE if op == Op.OPEN else Op.ABORT, Handle(handle=handle)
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
        size, digest = await run_blocking(_measure, source)
        spec = Upload(bucket=bucket, size=size, digest=digest)
        async with self._open(Op.UPLOAD, spec) as (handle, _):
            offset = 0
            while data := await run_blocking(source.read, BLOCK_BYTES):
                await self.invoke(
                    Op.WRITE, Chunk(handle=handle, offset=offset, data=pack(data))
                )
                offset += len(data)
            result = await self.invoke(Op.COMMIT, Offset(handle=handle, offset=offset))
            return _required(result.reference, "upload receipt")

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
                if not data or offset > ref.size:
                    raise BridgeProtocolError("wrong download offset")
                digest.update(data)
                if await run_blocking(target.write, data) != len(data):
                    raise OSError("incomplete write")
            if digest.hexdigest() != ref.digest:
                raise StateError(Status.INTEGRITY)
            await self.invoke(Op.FINISH, Offset(handle=handle, offset=offset))
