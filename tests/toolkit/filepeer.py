"""Scripted App Server peer for a single approval-gated file creation."""

from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
from typing import Any

COMPLETION_LOCK = "completion.lock"
INTERRUPT_BEFORE_COMPLETION = "interrupt-before-completion"


def send(**event: Any) -> None:
    print(json.dumps(event), flush=True)


def receive(method: str) -> None:
    assert json.loads(input())["method"] == method


def main() -> None:
    Path("filepeer.pid").write_text(str(os.getpid()))
    if os.environ.get("CAPTURE_TELEMETRY"):
        telemetry = {
            key: value
            for key, value in os.environ.items()
            if key.startswith(("TRACE", "AGENTMESH_TRACE", "OTEL_"))
        }
        Path("telemetry.json").write_text(json.dumps(telemetry))
    receive("initialize")
    send(id=1, result={})
    receive("initialized")
    receive("thread/start")
    send(
        id=2,
        result={
            "thread": {"id": "thread"},
            "approvalPolicy": "on-request",
            "approvalsReviewer": "user",
            "sandbox": {"type": "readOnly", "networkAccess": False},
        },
    )
    receive("turn/start")
    send(id=3, result={"turn": {"id": "turn"}})
    ids = {"turnId": "turn", "threadId": "thread"}
    path = Path("sample.txt").resolve()
    change = {"path": str(path), "kind": {"type": "add"}, "diff": "hello\n"}
    item = {"id": "file", "type": "fileChange", "changes": [change]}
    send(
        method="item/started", params={**ids, "item": {**item, "status": "inProgress"}}
    )
    send(
        id=4, method="item/fileChange/requestApproval", params={**ids, "itemId": "file"}
    )
    try:
        decision = json.loads(input())["result"]["decision"]
    except EOFError:
        return
    with Path("decisions").open("a") as log:
        log.write(decision + "\n")
    status = "declined"
    if decision == "accept":
        with path.open("x") as file:
            file.write(change["diff"])
        if Path(INTERRUPT_BEFORE_COMPLETION).exists():
            return
        with Path(COMPLETION_LOCK).open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
        status = "completed"
    send(method="item/completed", params={**ids, "item": {**item, "status": status}})
    send(
        method="turn/completed",
        params={**ids, "turn": {"id": "turn", "status": "completed"}},
    )


if __name__ == "__main__":
    main()
