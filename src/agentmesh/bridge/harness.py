"""Run one recorded harness CLI inside the guest with a turn placeholder."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path

from agentmesh.bridge.forward import serve
from agentmesh.contract.relay import PLACEHOLDER_ENV, SOCKET_ENV
from agentmesh.contract.trace import DELIVERY_ENV, WAKE_DELIVERY_FIELD

WORKSPACE = Path("/work")
LAUNCH = WORKSPACE / "launch.json"
CODEX_KEYS = ("CODEX_API_KEY", "OPENAI_API_KEY")
CLAUDE_KEYS = ("ANTHROPIC_API_KEY",)


async def run() -> int:
    launch = json.loads(LAUNCH.read_text())
    placeholder = os.environ[PLACEHOLDER_ENV]
    payload = sys.stdin.read()
    delivery = json.loads(os.environ[DELIVERY_ENV])
    wake = json.dumps(
        {WAKE_DELIVERY_FIELD: delivery, "payload": payload},
        ensure_ascii=False,
    ).encode()
    env = {
        "HOME": str(WORKSPACE),
        "PATH": "/bin",
        "TMPDIR": str(WORKSPACE),
        SOCKET_ENV: os.environ[SOCKET_ENV],
        **launch["env"],
        **{key: placeholder for key in _keys(launch["harness"])},
    }
    forwarder = asyncio.create_task(serve())
    try:
        process = await asyncio.create_subprocess_exec(
            *launch["argv"],
            env=env,
            cwd=WORKSPACE,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdin = process.stdin
        if stdin is None:
            return 1
        stdin.write(wake)
        await stdin.drain()
        stdin.close()
        await stdin.wait_closed()
        return await process.wait()
    finally:
        forwarder.cancel()
        await asyncio.gather(forwarder, return_exceptions=True)


def _keys(harness: str) -> tuple[str, ...]:
    if harness == "codex":
        return CODEX_KEYS
    if harness == "claude":
        return CLAUDE_KEYS
    raise ValueError("unsupported guest harness")


def main() -> None:
    raise SystemExit(asyncio.run(run()))


if __name__ == "__main__":
    main()
