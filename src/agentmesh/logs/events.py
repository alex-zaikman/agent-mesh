"""Allow only known mesh events and typed fields across the export boundary."""

import logging
from enum import StrEnum
from uuid import UUID


class ExportEvent(StrEnum):
    CONVERSATION_DECISION = "conversation decision"
    TASK_SUMMARY = "task summary"
    RUNTIME_WAKE = "runtime wake"
    DELIVERY_DECISION = "delivery decision"
    LAUNCH_STARTED = "launch started"
    LAUNCH_ENDED = "launch ended"
    LAUNCH_FAILED = "launch failed"
    MESH_OPENED = "mesh opened"
    MESH_OPENING = "mesh opening"
    MESH_ENDED = "mesh ended"


class ExportField(StrEnum):
    """Only these structured fields may cross the export boundary."""

    TASK_ID = "task_id"
    OPERATION_ID = "operation_id"
    MESSAGE_ID = "message_id"
    LAUNCH_ID = "launch_id"
    ATTEMPT = "attempt"
    TURNS = "turns"
    RETRIES = "retries"
    WAKES = "wakes"


class MeshLogs(logging.Filter):
    """Translate only known event names and typed mesh fields."""

    def filter(self, record: logging.LogRecord) -> bool | logging.LogRecord:
        event = record.msg
        if event == "%s" and isinstance(record.args, tuple) and len(record.args) == 1:
            event = record.args[0]
        if not isinstance(event, str) or event not in ExportEvent:
            return False
        clean = logging.LogRecord(self.name, record.levelno, "", 0, event, (), None)
        for field in ExportField:
            key = field.value
            value = vars(record).get(key)
            if key.endswith("_id") and isinstance(value, (UUID, str)):
                try:
                    setattr(clean, key, str(UUID(str(value))))
                except ValueError:
                    continue
            elif isinstance(value, int):
                setattr(clean, key, value)
        return clean
