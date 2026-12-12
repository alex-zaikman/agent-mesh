"""A real daemon whose replies are gated by a separate test connection."""

from __future__ import annotations

import json
import os
import select
import signal
import socket
import sys
from typing import BinaryIO

from agentmesh.logs.context import (
    current_correlation_id,
    current_delivery,
    wake_correlation,
)
from agentmesh.runtimes.channel import Record


class Peer:
    """Report what the daemon observes and wait for a test to release each gate."""

    def __init__(self, connection: socket.socket, commands: BinaryIO) -> None:
        self.connection = connection
        self.commands = commands
        self.turns = 0
        self.turn = 0

    def report(self, kind: str, **details: object) -> None:
        self.connection.sendall(json.dumps({"kind": kind, **details}).encode() + b"\n")

    def reply(self, kind: Record, **fields: object) -> None:
        _write(json.dumps({"type": kind, **fields}).encode() + b"\n")

    def read_wake(self) -> None:
        request = json.loads(sys.stdin.buffer.readline())
        if request["type"] != Record.WAKE or request["id"] != self.turn + 1:
            raise ValueError("invalid wake")
        self.turn = request["id"]
        self.turns += 1
        with wake_correlation(request):
            delivery = current_delivery()
            self.report(
                "turn",
                id=self.turn,
                count=self.turns,
                pid=os.getpid(),
                payload=request["payload"],
                **({"delivery": delivery.model_dump(mode="json")} if delivery else {}),
                correlation_id=str(identifier)
                if (identifier := current_correlation_id()) is not None
                else None,
            )

    def park_on_stop(self, _signal: int, _frame: object) -> None:
        self.report("stopping")
        self.connection.recv(1)
        os._exit(0)

    def exit_with_descendant(self) -> None:
        pid = os.fork()
        if pid:
            self.report("descendant", pid=pid)
            os._exit(17)
        if self.commands.readline() != b'["release"]\n':
            os._exit(2)
        self.report("channel closed", eof=os.read(0, 1) == b"")
        os._exit(0)

    def close_replies(self) -> None:
        with socket.socket(fileno=os.dup(1)) as endpoint:
            endpoint.shutdown(socket.SHUT_WR)

    def run(self) -> None:
        self.report(
            "started",
            pid=os.getpid(),
            pgid=os.getpgrp(),
            env=dict(os.environ),
            stdio_blocking=[os.get_blocking(0), os.get_blocking(1)],
        )
        for line in self.commands:
            match json.loads(line):
                case ["ready"]:
                    self.reply(Record.READY)
                case ["read"]:
                    self.read_wake()
                case ["watch write"]:
                    select.select([0], [], [])
                    self.report("write readable")
                case ["accepted"]:
                    self.reply(Record.ACCEPTED, id=self.turn)
                case ["done"]:
                    self.reply(Record.DONE, id=self.turn)
                case ["reply", raw]:
                    _write(bytes.fromhex(raw))
                case ["reply and signal", raw, port]:
                    _write(bytes.fromhex(raw))
                    with socket.create_connection((sys.argv[1], port)):
                        pass
                case ["close replies"]:
                    self.close_replies()
                case ["partial reply", raw]:
                    _write(bytes.fromhex(raw))
                    self.close_replies()
                case ["park on stop"]:
                    signal.signal(signal.SIGTERM, self.park_on_stop)
                    self.report("armed")
                case ["exit"]:
                    raise SystemExit(17)
                case ["exit with descendant"]:
                    self.exit_with_descendant()
                case unexpected:
                    raise ValueError(f"unknown command {unexpected!r}")


def _write(data: bytes) -> None:
    sys.stdout.buffer.write(data)
    sys.stdout.buffer.flush()


def main() -> None:
    address, port = sys.argv[1:]
    with (
        socket.create_connection((address, int(port))) as connection,
        connection.makefile("rb") as commands,
    ):
        Peer(connection, commands).run()


if __name__ == "__main__":
    main()
