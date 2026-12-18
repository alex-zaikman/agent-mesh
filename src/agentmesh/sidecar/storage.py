"""Launch-scoped authority, resource accounting and session-owned state handles."""

from __future__ import annotations

import asyncio
import hashlib
import io
import logging
import tempfile
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from threading import Lock
from uuid import UUID, uuid4

from agentmesh.bus.storage import STORAGE_ERRORS, Backend, Refusal, Watch, translate
from agentmesh.contract.files import (
    Chunk,
    Handle,
    Key,
    Offset,
    Put,
    Reference,
    Result,
    StateReply,
    StateRequest,
    Upload,
    pack,
    unpack,
)
from agentmesh.contract.storage import BLOCK_BYTES, MUTATIONS, STATE_TIMEOUT, Op, Status
from agentmesh.contract.trace import new_trace_id
from agentmesh.logs.context import current_trace_id
from agentmesh.proc.tasks import run_blocking
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.telemetry import context as ot
from agentmesh.telemetry import names

logger = logging.getLogger(__name__)


@dataclass
class Budget:
    handles: int
    space: int

    def take(self, size: int) -> None:
        if not self.handles or size > self.space:
            raise Refusal(Status.FULL)
        self.handles -= 1
        self.space -= size

    def give(self, size: int) -> None:
        self.handles += 1
        self.space += size


@dataclass
class Authority:
    launch: UUID
    backends: dict[str, Backend]
    allowed: dict[Op, list[str]]
    mesh: Budget
    settings: SidecarSettings
    local: Budget = field(init=False)
    stopped: bool = False

    def __post_init__(self) -> None:
        self.local = Budget(
            self.settings.state_handles, self.settings.state_spool_bytes
        )

    def check(self, op: Op, name: str) -> Backend:
        if self.stopped or name not in self.allowed.get(op, ()):
            raise Refusal(Status.DENIED)
        return self.backends[name]


class Spool(io.BufferedIOBase):
    """Serialize executor I/O and closure on a private, size-limited file."""

    def __init__(self, limit: int) -> None:
        super().__init__()
        self.lock = Lock()
        self.file = tempfile.TemporaryFile()  # noqa: SIM115 - owned by this stream
        self.limit = limit
        self.digest = hashlib.sha256()

    def write(self, data: bytes) -> int:  # pyrefly: ignore [bad-override]
        with self.lock:
            return self._write(data)

    def _write(self, data: bytes) -> int:
        if self.file.tell() + len(data) > self.limit:
            raise Refusal(Status.INTEGRITY)
        n = self.file.write(data)
        self.digest.update(data[:n])
        return n

    def readinto(self, buffer: bytearray) -> int:  # pyrefly: ignore [bad-override]
        with self.lock:
            return self.file.readinto(buffer)

    def block(self) -> bytes:
        with self.lock:
            return self.file.read(BLOCK_BYTES)

    def verify(self, ref: Reference) -> None:
        if self.file.tell() != ref.size or self.digest.hexdigest() != ref.digest:
            raise Refusal(Status.INTEGRITY)
        self.file.seek(0)

    def close(self) -> None:
        with self.lock:
            self.file.close()
        super().close()


@dataclass
class Transfer:
    ref: Reference
    spool: Spool
    uploading: bool

    async def step(self, backend: Backend, op: Op, args: Offset) -> Result:
        if args.offset != self.spool.file.tell():
            raise Refusal(Status.INVALID)
        if self.uploading:
            return await self._upload(backend, op, args)
        return await self._download(op)

    async def _upload(self, backend: Backend, op: Op, args: Offset) -> Result:
        if op == Op.COMMIT:
            self.spool.verify(self.ref)
            async with backend.open() as storage:
                await storage.upload(self.ref, self.spool)
            return Result(reference=self.ref, offset=self.ref.size)
        if op != Op.WRITE or not isinstance(args, Chunk):
            raise Refusal(Status.INVALID)
        data = unpack(args.data)
        if not data:
            raise Refusal(Status.INVALID)
        await run_blocking(self.spool.write, data)
        return Result(offset=self.spool.file.tell())

    async def _download(self, op: Op) -> Result:
        if op == Op.READ:
            data = await run_blocking(self.spool.block)
            return Result(data=pack(data), offset=self.spool.file.tell())
        if op == Op.FINISH and self.spool.file.tell() == self.ref.size:
            return Result(offset=self.ref.size)
        raise Refusal(Status.INVALID)


@dataclass
class Active:
    bucket: str
    handle: UUID
    resource: Watch | Transfer

    async def step(self, backend: Backend, op: Op, args: Handle) -> Result:
        match self.resource, op:
            case Watch() as watch, Op.NEXT:
                return await watch.next()
            case Watch(), Op.CLOSE:
                return Result()
            case Transfer(), Op.ABORT:
                return Result()
            case Transfer() as transfer, _ if isinstance(args, Offset):
                return await transfer.step(backend, op, args)
        raise Refusal(Status.INVALID)


class StateSession:
    """At most one watch or transfer per dedicated bridge socket."""

    def __init__(self, authority: Authority) -> None:
        self.auth = authority
        self.stack = AsyncExitStack()
        self.active: Active | None = None

    async def close(self) -> None:
        self.active = None
        await self.stack.aclose()

    def reserve(self, stack: AsyncExitStack, size: int) -> None:
        for budget in (self.auth.local, self.auth.mesh):
            budget.take(size)
            stack.callback(budget.give, size)

    async def execute(self, request: StateRequest) -> Result:
        try:
            async with asyncio.timeout(STATE_TIMEOUT):
                result = await self._dispatch(request)
        except STORAGE_ERRORS as exc:
            result = Result(status=translate(exc, request.op in MUTATIONS))
        except Exception as exc:  # noqa: BLE001 - contain adapter failures on the requesting socket
            logger.warning("State operation failed (%s)", type(exc).__name__)
            result = Result(
                status=Status.UNKNOWN if request.op in MUTATIONS else Status.UNAVAILABLE
            )
        args = request.arguments
        bucket = (
            (self.active.bucket if self.active else None)
            if isinstance(args, Handle)
            else args.bucket
        )
        backend = self.auth.backends.get(bucket) if bucket else None
        ot.counter(names.STATE).add(
            1,
            {
                names.OPERATION: request.op,
                names.OUTCOME: result.status,
                names.STORE: backend.bucket.kind if backend else "unknown",
            },
        )
        if result.status not in (
            Status.OK,
            Status.IDLE,
            Status.MISSING,
        ) or request.op in (Op.COMMIT, Op.FINISH, Op.CLOSE, Op.ABORT):
            await self.close()
        return result

    async def _dispatch(self, request: StateRequest) -> Result:
        op, args = request.op, request.arguments
        if isinstance(args, Handle):
            return await self._continue(op, args)
        if self.active:
            raise Refusal(Status.INVALID)
        backend = self.auth.check(op, args.bucket)
        if isinstance(args, Put) and args.expected is not None:
            self.auth.check(Op.GET, args.bucket)
        size = args.size if isinstance(args, Upload) else 0
        if size > backend.bucket.limit:
            raise Refusal(Status.FULL)
        async with AsyncExitStack() as stack:
            self.reserve(stack, size)
            if isinstance(args, Key) and op != Op.OPEN:
                async with backend.open() as storage:
                    return await storage.key(op, args, self.auth.launch)
            handle = uuid4()
            resource, result = await _open_resource(stack, backend, op, args)
            self.active = Active(args.bucket, handle, resource)
            self.stack = stack.pop_all()
            return result.model_copy(update={"handle": handle})

    async def _continue(self, op: Op, args: Handle) -> Result:
        current = self.active
        if current is None or current.handle != args.handle:
            raise Refusal(Status.DENIED)
        backend = self.auth.check(op, current.bucket)
        result = await current.step(backend, op, args)
        return result.model_copy(update={"handle": args.handle})


async def _open_resource(
    stack: AsyncExitStack, backend: Backend, op: Op, args: Key | Upload
) -> tuple[Watch | Transfer, Result]:
    if isinstance(args, Key):
        storage = await stack.enter_async_context(backend.open())
        watch = await stack.enter_async_context(storage.watch(args.key))
        return watch, watch.current

    spool = stack.enter_context(Spool(args.size))
    if isinstance(args, Reference):
        ref = args
        async with backend.open() as storage:
            await storage.download(ref, spool)
        spool.verify(ref)
    else:
        ref = Reference(**args.model_dump(), object_id=uuid4())
    return Transfer(ref, spool, op == Op.UPLOAD), Result(offset=0)


def reply(request: StateRequest, result: Result) -> StateReply:
    return StateReply(
        id=request.id,
        trace_id=current_trace_id() or new_trace_id(),
        operation_id=request.operation_id,
        op=request.op,
        result=result,
    )
