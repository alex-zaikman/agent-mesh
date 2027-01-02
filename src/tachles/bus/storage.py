"""Scoped storage operations. Each context owns its broker connection."""

from __future__ import annotations

import asyncio
from base64 import urlsafe_b64encode
from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from dataclasses import dataclass, field
from io import BufferedIOBase
from uuid import UUID, uuid4

from nats.errors import Error
from nats.js import JetStreamContext
from nats.js.api import ObjectInfo
from nats.js.errors import (
    APIError,
    BadObjectMetaError,
    DigestMismatchError,
    KeyNotFoundError,
    KeyWrongLastSequenceError,
    ObjectNotFoundError,
)
from nats.js.kv import KeyValue

from tachles.bus.client import Connection, _jetstream, connect
from tachles.bus.errors import WRONG_SEQUENCE, BusError, StreamFull, failure
from tachles.contract.files import Key, Lease, Put, Reference, Result, pack, unpack
from tachles.contract.storage import STATE_TIMEOUT, Bucket, Op, Status

# Leave time to clean up chunk groups after an unconfirmed publication.
REQUEST_TIMEOUT = 5


class Refusal(Exception):
    def __init__(self, status: Status) -> None:
        self.status = status
        super().__init__(status)


@dataclass(frozen=True)
class Backend:
    bucket: Bucket
    url: str
    user: str
    password: str = field(repr=False)
    inbox: str

    def connection(self) -> AbstractAsyncContextManager[Connection]:
        return connect(
            self.url,
            user=self.user,
            password=self.password,
            inbox_prefix=self.inbox,
            reconnect=False,
            bounded_close=True,
        )

    @asynccontextmanager
    async def open(self) -> AsyncGenerator[Storage]:
        async with self.connection() as connection:
            yield Storage(_jetstream(connection, REQUEST_TIMEOUT), self.bucket)


def translate(error: Exception, mutation: bool) -> Status:
    if isinstance(error, Refusal):
        return error.status
    if isinstance(error, ObjectNotFoundError):
        return Status.MISSING
    if isinstance(error, (DigestMismatchError, BadObjectMetaError)):
        return Status.INTEGRITY
    if isinstance(failure(error), StreamFull):
        return Status.FULL
    return Status.UNKNOWN if mutation else Status.UNAVAILABLE


STORAGE_ERRORS = (Error, BusError, TimeoutError, OSError, Refusal)


def _value(entry: KeyValue.Entry) -> Result:
    return Result(revision=str(entry.revision), data=pack(entry.value or b""))


async def _get(kv: KeyValue, key: str) -> Result:
    try:
        return _value(await kv.get(key))
    except KeyNotFoundError:
        return Result(status=Status.MISSING)


async def _update_lease(kv: KeyValue, op: Op, lease: Lease, owner: UUID) -> Result:
    entry = await kv.get(lease.key)
    identity = owner.bytes + lease.acquisition.bytes
    if (
        not entry.revision
        or entry.revision != int(lease.revision)
        or entry.value != identity
    ):
        raise Refusal(Status.LOST)
    if op == Op.RELEASE:
        await kv.delete(lease.key, last=entry.revision)
        return Result()
    rev = await kv.update(lease.key, identity, last=entry.revision)
    return Result(acquisition=lease.acquisition, revision=str(rev))


class Watch:
    def __init__(self, kv: KeyValue, key: str) -> None:
        self.kv = kv
        self.key = key
        self.current = Result(status=Status.MISSING)
        self.changed = asyncio.Event()
        self.failed = False

    def observe(self, result: Result) -> None:
        if int(result.revision or 0) > int(self.current.revision or 0):
            self.current = result
            self.changed.set()

    async def drain(self, watcher: KeyValue.KeyWatcher) -> None:
        try:
            async for entry in watcher:
                if entry is not None:
                    self.observe(_value(entry))
        finally:
            self.failed = True
            self.changed.set()

    async def next(self) -> Result:
        try:
            async with asyncio.timeout(STATE_TIMEOUT / 2):
                await self.changed.wait()
        except TimeoutError:
            # A reset or dropped final update must not leave a reader stale forever.
            self.observe(await _get(self.kv, self.key))
            if not self.changed.is_set():
                return Result(status=Status.IDLE)
        if self.failed:
            raise Refusal(Status.UNAVAILABLE)
        self.changed.clear()
        return self.current


@dataclass
class Storage:
    js: JetStreamContext
    bucket: Bucket

    async def key(self, op: Op, args: Key, owner: UUID) -> Result:
        kv = await self.js.key_value(self.bucket.physical)
        try:
            if op == Op.GET:
                return await _get(kv, args.key)
            if isinstance(args, Put):
                return await self._put(kv, args)
            if op == Op.ACQUIRE:
                uid = uuid4()
                rev = await kv.create(args.key, owner.bytes + uid.bytes)
                return Result(acquisition=uid, revision=str(rev))
            if not isinstance(args, Lease):
                raise Refusal(Status.INVALID)
            return await _update_lease(kv, op, args, owner)
        except APIError as exc:
            # A failed create can race expiry during nats-py's tombstone lookup.
            if (
                not isinstance(exc, (KeyNotFoundError, KeyWrongLastSequenceError))
                and exc.err_code not in WRONG_SEQUENCE
            ):
                raise
            return Result(
                status=Status.LOST if isinstance(args, Lease) else Status.CONFLICT
            )

    async def _put(self, kv: KeyValue, args: Put) -> Result:
        data = unpack(args.data)
        if len(data) > self.bucket.limit:
            raise Refusal(Status.FULL)
        match args.expected:
            case None:
                rev = await kv.put(args.key, data)
            case "0":
                rev = await kv.create(args.key, data)
            case expected:
                rev = await kv.update(args.key, data, last=int(expected))
        return Result(revision=str(rev))

    @asynccontextmanager
    async def watch(self, key: str) -> AsyncGenerator[Watch]:
        kv = await self.js.key_value(self.bucket.physical)
        watcher = await kv.watch(key, inactive_threshold=STATE_TIMEOUT)
        feed = Watch(kv, key)
        task = asyncio.create_task(feed.drain(watcher))
        try:
            feed.observe(await _get(kv, key))
            feed.changed.clear()
            yield feed
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
            with suppress(Error):
                await watcher.stop()

    async def upload(self, ref: Reference, file: BufferedIOBase) -> None:
        store = await self.js.object_store(self.bucket.physical)
        info = await store.put(str(ref.object_id), file)
        _verify(info, ref, self.bucket)

    async def download(self, ref: Reference, file: BufferedIOBase) -> None:
        store = await self.js.object_store(self.bucket.physical)
        _verify(await store.get_info(str(ref.object_id)), ref, self.bucket)
        result = await store.get(str(ref.object_id), writeinto=file)
        _verify(result.info, ref, self.bucket)


DIGEST_PREFIX = "SHA-256="


def object_digest(digest: bytes) -> str:
    return DIGEST_PREFIX + urlsafe_b64encode(digest).decode()


def _verify(info: ObjectInfo, ref: Reference, b: Bucket) -> None:
    digest = object_digest(bytes.fromhex(ref.digest))
    if (
        info.is_link()
        or info.bucket != b.physical
        or info.name != str(ref.object_id)
        or info.size != ref.size
        or info.digest != digest
    ):
        raise Refusal(Status.INTEGRITY)
