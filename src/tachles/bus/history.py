"""Store retained task decisions separately from deliverable work."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from nats.js.api import (
    DiscardPolicy,
    Header,
    PersistMode,
    RetentionPolicy,
    StorageType,
    StreamConfig,
    StreamInfo,
)
from nats.js.errors import APIError, NotFoundError

from tachles.bus.client import Connection, _absent, _call, _jetstream
from tachles.bus.errors import WRONG_SEQUENCE, PayloadTooLarge, Rejected
from tachles.bus.streams import _require_compatible_stream, header_size
from tachles.contract.subjects import (
    TASK_HISTORY_EMPTY,
    TASK_HISTORY_MARKER,
    TaskSubjects,
)

# JetStream JSNoMessageFoundErr.
_NO_MESSAGE = 10037
_UNSAFE_HISTORY = "unsafe or incomplete task history"


class PositionChanged(Rejected):
    """Another writer advanced the subject."""


@dataclass(frozen=True, slots=True)
class Message:
    sequence: int
    subject: str
    data: bytes


@dataclass(frozen=True, slots=True)
class TaskStream:
    connection: Connection
    subjects: TaskSubjects
    timeout: float
    replicas: int = 1

    def _config(self, capacity: int) -> StreamConfig:
        if capacity <= 0:
            raise ValueError("task history requires a finite byte limit")
        return StreamConfig(
            name=self.subjects.stream,
            subjects=[self.subjects.marker, self.subjects.pattern],
            storage=StorageType.FILE,
            retention=RetentionPolicy.LIMITS,
            discard=DiscardPolicy.NEW,
            max_bytes=capacity,
            deny_delete=True,
            deny_purge=True,
            num_replicas=self.replicas,
        )

    async def position(self) -> int:
        last_seq, _created = await self.snapshot()
        return last_seq

    async def snapshot(self) -> tuple[int, datetime]:
        """Return the verified end of history and the stream creation time."""
        info = await self._verified_info()
        if info.created is None:
            raise Rejected(_UNSAFE_HISTORY)
        return info.state.last_seq, info.created

    async def _verified_info(self) -> StreamInfo:
        js = _jetstream(self.connection, self.timeout)
        info = await _call(js.stream_info(self.subjects.stream))
        self._require_retained(info)
        marker = await _call(js.get_msg(self.subjects.stream, seq=TASK_HISTORY_MARKER))
        if (
            marker.subject != self.subjects.marker
            or marker.data != self.subjects.mesh.bytes
        ):
            raise Rejected("task history identity mismatch")
        live = await _call(js.stream_info(self.subjects.stream))
        if live.created != info.created:
            raise Rejected("replaced task history")
        self._require_retained(live)
        return live

    async def read(
        self, after: int, through: int, task: UUID | None = None
    ) -> AsyncIterator[Message]:
        """Read a bounded prefix or one task's suffix in stream order."""
        js = _jetstream(self.connection, self.timeout)
        subject = self.subjects.task(task) if task else None
        cursor = after + 1
        while cursor <= through:
            try:
                raw = await _call(
                    js.get_msg(
                        self.subjects.stream,
                        seq=cursor,
                        subject=subject,
                        next=bool(subject),
                    )
                )
            except Rejected as error:
                if (
                    subject
                    and isinstance(error.__cause__, NotFoundError)
                    and error.__cause__.err_code == _NO_MESSAGE
                ):
                    return
                raise
            if not raw.seq or raw.seq < cursor or not raw.subject or not raw.data:
                raise Rejected("invalid task history record")
            if subject:
                if raw.subject != subject:
                    raise Rejected("unexpected task subject")
                if raw.seq > through:
                    return
            elif raw.seq != cursor:
                raise Rejected("task history gap")
            yield Message(raw.seq, raw.subject, raw.data)
            cursor = raw.seq + 1

    async def append(self, task: UUID, previous: int, data: bytes) -> int:
        return await self._publish(self.subjects.task(task), previous, data)

    async def _publish(self, subject: str, previous: int, data: bytes) -> int:
        headers = {
            Header.EXPECTED_STREAM.value: self.subjects.stream,
            Header.EXPECTED_LAST_SUBJECT_SEQUENCE.value: str(previous),
        }
        if len(data) + header_size(headers) > self.connection.max_payload:
            raise PayloadTooLarge
        js = _jetstream(self.connection, self.timeout)
        try:
            ack = await _call(
                js.publish(subject, data, timeout=self.timeout, headers=headers)
            )
        except Rejected as error:
            cause = error.__cause__
            if isinstance(cause, APIError) and cause.err_code in WRONG_SEQUENCE:
                raise PositionChanged from error
            raise
        if ack.duplicate or ack.stream != self.subjects.stream or ack.seq <= previous:
            raise Rejected("unconfirmed task write")
        return ack.seq

    def _require_retained(self, info: StreamInfo) -> None:
        self._require_history_config(info.config)
        state = info.state
        if (
            state.first_seq != TASK_HISTORY_MARKER
            or not state.messages
            or state.messages != state.last_seq
            or state.lost
        ):
            raise Rejected(_UNSAFE_HISTORY)

    def _require_history_config(self, config: StreamConfig) -> None:
        if config.max_bytes is None or config.max_bytes <= 0:
            raise Rejected("unbounded task history")
        self._require_safe_config(config, self._config(config.max_bytes))

    def _require_safe_config(
        self, config: StreamConfig, expected: StreamConfig
    ) -> None:
        if set(config.subjects or ()) != set(expected.subjects or ()):
            raise Rejected("incompatible task history")
        _require_compatible_stream(config, expected)
        if (
            config.num_replicas != self.replicas
            or not config.deny_delete
            or not config.deny_purge
            or config.allow_rollup_hdrs
            or config.allow_msg_ttl
            or config.allow_msg_schedules
            or config.allow_msg_counter
            or config.no_ack
            or config.sealed
            or config.sources
            or config.mirror
            or config.subject_transform
            or config.republish
            or config.persist_mode == PersistMode.ASYNC
        ):
            raise Rejected(_UNSAFE_HISTORY)

    async def _empty(self) -> bool:
        """Return whether a compatible stream still lacks its identity marker."""
        js = _jetstream(self.connection, self.timeout)
        info = await _call(js.stream_info(self.subjects.stream))
        self._require_history_config(info.config)
        return not info.state.messages


async def provision(stream: TaskStream, capacity: int) -> None:
    """Create a fresh generation, finishing an interrupted empty stream."""
    js = _jetstream(stream.connection, stream.timeout)
    if await _absent(js.stream_info(stream.subjects.stream)):
        await _call(js.add_stream(stream._config(capacity)))
    elif not await stream._empty():
        raise Rejected("task history already exists")
    seq = await stream._publish(
        stream.subjects.marker, TASK_HISTORY_EMPTY, stream.subjects.mesh.bytes
    )
    if seq != TASK_HISTORY_MARKER or await stream.position() != TASK_HISTORY_MARKER:
        raise Rejected("unexpected initial history")


async def reopen(stream: TaskStream) -> None:
    """Verify an existing generation. Missing history is never recreated."""
    await stream.snapshot()


async def grow(stream: TaskStream, capacity: int) -> None:
    """Allow an operator to increase space only on the verified history."""
    before = await stream.position()
    js = _jetstream(stream.connection, stream.timeout)
    config = (await _call(js.stream_info(stream.subjects.stream))).config
    if not config.max_bytes or capacity < config.max_bytes:
        raise Rejected("task capacity must increase")
    if capacity == config.max_bytes:
        return
    await _call(js.update_stream(config.evolve(max_bytes=capacity)))
    live = await _call(js.stream_info(stream.subjects.stream))
    if live.config.max_bytes != capacity or await stream.position() < before:
        raise Rejected("task history growth unconfirmed")
