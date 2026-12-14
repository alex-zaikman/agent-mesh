"""Host declarations and the capability vocabulary shared by SDK and MCP."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated

from pydantic import AfterValidator, Field

from agentmesh.contract.errors import ContractError
from agentmesh.contract.subjects import NAME_TOKEN
from agentmesh.contract.wire import MAX_COUNT

BLOCK_BYTES = 128 * 1024
STATE_OPTION = "--state"
MAX_NAME = 128


def token(value: str) -> str:
    if (
        not isinstance(value, str)
        or len(value) > MAX_NAME
        or not NAME_TOKEN.fullmatch(value)
    ):
        raise ContractError("invalid state name")
    return value


Name = Annotated[str, Field(max_length=MAX_NAME), AfterValidator(token)]


class Store(StrEnum):
    KV = "kv"
    LEASE = "lease"
    OBJECT = "object"


class Access(StrEnum):
    READ = "read"
    WRITE = "write"
    WATCH = "watch"
    LEASE = "lease"
    DOWNLOAD = "download"
    UPLOAD = "upload"


RIGHTS = {
    Store.KV: {Access.READ, Access.WRITE, Access.WATCH},
    Store.LEASE: {Access.LEASE},
    Store.OBJECT: {Access.DOWNLOAD, Access.UPLOAD},
}


@dataclass(frozen=True)
class Bucket:
    name: str
    kind: Store
    quota: int
    limit: int = BLOCK_BYTES
    ttl: int = 0

    def __post_init__(self) -> None:
        token(self.name)
        if not isinstance(self.kind, Store) or any(
            type(n) is not int or not 0 <= n <= MAX_COUNT
            for n in (self.quota, self.limit, self.ttl)
        ):
            raise ContractError("invalid bucket")
        if (
            not self.quota
            or not self.limit
            or (self.kind == Store.LEASE) != bool(self.ttl)
        ):
            raise ContractError("invalid quota, size or lease TTL")
        if self.kind == Store.KV and self.limit > BLOCK_BYTES:
            raise ContractError("value exceeds wire budget")

    @property
    def physical(self) -> str:
        return f"mesh_{self.kind}_{self.name}"

    @property
    def stream(self) -> str:
        return ("OBJ_" if self.kind == Store.OBJECT else "KV_") + self.physical

    def permissions(self) -> tuple[str, ...]:
        stream = self.stream
        subjects = [
            f"$JS.API.STREAM.INFO.{stream}",
            f"$JS.API.STREAM.MSG.GET.{stream}",
            f"$JS.API.CONSUMER.CREATE.{stream}",
            f"$JS.API.CONSUMER.INFO.{stream}.*",
            f"$JS.FC.{stream}.*.*",
            f"$JS.FC.*.*.{stream}.*.*",
        ]
        if self.kind == Store.OBJECT:
            subjects.extend((f"$O.{self.physical}.>", f"$JS.API.STREAM.PURGE.{stream}"))
        else:
            subjects.append(f"$KV.{self.physical}.*")
        return tuple(subjects)


@dataclass(frozen=True)
class StateGrant:
    bucket: str
    rights: frozenset[Access]

    def __post_init__(self) -> None:
        token(self.bucket)
        rights = frozenset(self.rights)
        if (
            not rights
            or not all(isinstance(r, Access) for r in rights)
            or not any(rights <= allowed for allowed in RIGHTS.values())
        ):
            raise ContractError("invalid state rights")
        if Access.WATCH in rights and Access.READ not in rights:
            raise ContractError("watch requires read")
        object.__setattr__(self, "rights", rights)


class Op(StrEnum):
    GET = "kv_get"
    PUT = "kv_put"
    OPEN = "watch_open"
    NEXT = "watch_next"
    CLOSE = "watch_close"
    ACQUIRE = "lease_acquire"
    RENEW = "lease_renew"
    RELEASE = "lease_release"
    UPLOAD = "upload_begin"
    WRITE = "upload_chunk"
    COMMIT = "upload_finish"
    DOWNLOAD = "download_begin"
    READ = "download_chunk"
    FINISH = "download_finish"
    ABORT = "transfer_abort"


TOOLS = {
    Access.READ: (Op.GET,),
    Access.WRITE: (Op.PUT,),
    Access.WATCH: (Op.OPEN, Op.NEXT, Op.CLOSE),
    Access.LEASE: (Op.ACQUIRE, Op.RENEW, Op.RELEASE),
    Access.UPLOAD: (Op.UPLOAD, Op.WRITE, Op.COMMIT, Op.ABORT),
    Access.DOWNLOAD: (Op.DOWNLOAD, Op.READ, Op.FINISH, Op.ABORT),
}


def tools(grants: tuple[StateGrant, ...]) -> dict[Op, list[str]]:
    result: dict[Op, list[str]] = {}
    for grant in grants:
        operations = (op for right in sorted(grant.rights) for op in TOOLS[right])
        for op in operations:
            names = result.setdefault(op, [])
            if grant.bucket not in names:
                names.append(grant.bucket)
    return result


class Status(StrEnum):
    OK = "ok"
    DENIED = "denied"
    MISSING = "missing"
    CONFLICT = "conflict"
    LOST = "lost"
    FULL = "exhausted"
    INVALID = "invalid"
    INTEGRITY = "integrity"
    UNKNOWN = "unknown"
    UNAVAILABLE = "unavailable"
    IDLE = "idle"


MUTATIONS = {Op.PUT, Op.ACQUIRE, Op.RENEW, Op.RELEASE, Op.COMMIT}
STATE_TIMEOUT = 30
