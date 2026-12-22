"""Exercise command handoff through the guest relay on real pipes."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from agentmesh.bridge.relay import probe
from agentmesh.contract.protocol import Wait, encode_frame
from agentmesh.contract.relay import CHUNK_SIZE, RelayExit
from tests.toolkit.guest import guest, one_way_socket, start


class TestGuestRelay:
    async def test_probe_rejects_a_broken_return_path(self) -> None:
        challenge = b"round-trip"
        async with one_way_socket(challenge) as (listener, path):
            with pytest.raises(ConnectionError):
                await probe(listener, path, challenge)

    async def test_literal_command_only_runs_after_start_and_gets_exact_stdin(
        self, tmp_path: Path
    ) -> None:
        log = tmp_path / "child"
        async with guest(
            "/bin/sh",
            "-c",
            'printf "%s|%s|%s|" "$1" "$2" "$3" > "$4"; cat >> "$4"; echo ignored; echo ignored >&2',
            "guest",
            "$HOME",
            "",
            'quote " Δ',
            str(log),
        ) as relay:
            assert not log.exists()
            await start(relay, "one\ntwo")
            assert (
                await relay.wait(),
                await relay.stdout.read(),
                await relay.stderr.read(),
                log.read_text(),
            ) == (0, b"", b"", '$HOME||quote " Δ|one\ntwo')

    async def test_start_placeholder_is_exported_to_the_child(
        self, tmp_path: Path
    ) -> None:
        log = tmp_path / "placeholder"
        async with guest(
            "/bin/sh",
            "-c",
            'printf "%s" "$AGENTMESH_PLACEHOLDER" > "$1"',
            "guest",
            str(log),
        ) as relay:
            await start(relay, "payload", placeholder="turn-token")
            assert (await relay.wait(), log.read_text()) == (0, "turn-token")

    @pytest.mark.parametrize(
        ("code", "outcome"),
        [
            ("import sys;sys.stdin.read();sys.exit(7)", RelayExit.CHILD),
            ("import os;os.close(0)", RelayExit.INPUT),
        ],
    )
    async def test_failed_input_or_child_exit_is_visible(
        self, code: str, outcome: RelayExit
    ) -> None:
        async with guest(sys.executable, "-c", code) as relay:
            await start(relay, "a" * (CHUNK_SIZE * 6))
            assert await relay.wait() == outcome

    async def test_guest_can_exchange_before_draining_large_input(self) -> None:
        program = """
import os,socket,sys
from agentmesh.contract.relay import SOCKET_ENV
with socket.socket(socket.AF_UNIX) as s:
    s.connect(os.environ[SOCKET_ENV])
    s.sendall(b"request")
    assert s.recv(2)==b"ok"
    assert len(sys.stdin.buffer.read())==int(sys.argv[1])
"""
        payload = "b" * (CHUNK_SIZE * 6)
        async with guest(sys.executable, "-c", program, str(len(payload))) as relay:
            await start(relay, payload)
            assert await relay.stdout.readexactly(7) == b"request"
            relay.stdin.write(b"ok")
            assert await relay.wait() == 0

    async def test_client_close_before_reply_fails_the_relay(self) -> None:
        program = """
import os,socket,sys
from agentmesh.contract.relay import SOCKET_ENV
with socket.socket(socket.AF_UNIX) as client:
    client.connect(os.environ[SOCKET_ENV])
    client.sendall(sys.argv[1].encode())
    sys.stdin.buffer.read()
"""
        request = encode_frame(Wait(id=1, timeout=0.0))
        async with guest(sys.executable, "-c", program, request.decode()) as relay:
            await start(relay, "test")
            assert await relay.stdout.readexactly(len(request)) == request
            assert await relay.wait() == RelayExit.TRANSPORT
