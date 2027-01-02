"""A provider-free agent using its own interpreter and the private stdio shim."""

import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

import pydantic

assert pydantic.__version__ == "2.12.5"
assert os.getuid() != 0 and not os.access("/bin/tachles-mcp", os.W_OK)
assert not any(Path("/proc/self/fd", str(i)).exists() for i in range(3, 128))
assert Path("id").read_text() == sys.argv[1]
assert Path("/input/id").read_text() == sys.argv[1]
Path("id").write_text("edited")
assert Path("/input/id").read_text() == sys.argv[1]
assert not Path(
    "/usr/local/tachles/lib/python3.14/site-packages/tachles/credentials"
).exists()
assert not any(key.startswith(("NATS_", "AWS_")) for key in os.environ)
Path("fresh").touch(exist_ok=False)
payload = sys.stdin.read()
delivery = json.loads(os.environ["TACHLES_DELIVERY"])
with subprocess.Popen(
    ["/bin/tachles-mcp"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
) as shim:

    def call(method, params, number=None):
        msg = {"jsonrpc": "2.0", "method": method, "params": params}
        if number is not None:
            msg["id"] = number
        print(json.dumps(msg), file=shim.stdin, flush=True)
        if number is not None:
            return json.loads(shim.stdout.readline())["result"]

    call(
        "initialize",
        {
            "protocolVersion": "2025-11-25",
            "capabilities": {},
            "clientInfo": {"name": "vm", "version": "1"},
        },
        0,
    )
    call("notifications/initialized", {})
    tools = {tool["name"] for tool in call("tools/list", {}, 1)["tools"]}
    assert tools == {"send_message", "ask"}
    message = {
        "payload": payload,
        "conversation_id": delivery["conversation_id"],
        "in_reply_to": delivery["message_id"],
    }
    args = dict(message, action="result")

    def send(arguments, number):
        return call(
            "tools/call", {"name": "send_message", "arguments": arguments}, number
        )

    stale = send(dict(args, in_reply_to=str(uuid4())), 2)
    assert stale["isError"]
    step, target = sys.argv[2:]
    if step in {"ask", "hang"}:
        answer = call(
            "tools/call", {"name": "ask", "arguments": dict(message, peer=target)}, 3
        )
        assert answer["structuredContent"]["payload"] == payload
        if step == "hang" and payload in ("hang", json.dumps("hang")):
            signal.pause()
    else:
        denied = send(dict(args, action={"delegate_to": target}), 3)
        assert denied["structuredContent"]["code"] == "permission"
    assert "message_id" in send(args, 4)["structuredContent"]
    shim.stdin.close()
    assert shim.wait() == 0
