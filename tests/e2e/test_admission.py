"""Admit independent hosts and retire one while its peer stays connected."""

from __future__ import annotations

import asyncio
import ssl
from pathlib import Path

import pytest

from tachles.broker.server import HOST
from tachles.bus.client import connect
from tachles.bus.errors import ConnectionFailed
from tachles.spawner.revocation import NotRevoked, confirm_refused
from tachles.spawner.transport import direct_endpoint
from tests.toolkit import admission
from tests.toolkit.admitted import (
    admitted,
    assert_refused_logins,
    credentials,
    retired,
    role,
    wait_for_violations,
)
from tests.toolkit.broker_relay import BrokerRelay
from tests.toolkit.hub import BOTH, HOSTS, SURVIVOR, certificate, reload_users, render
from tests.toolkit.peers import rejecting_peer
from tests.toolkit.processes import HUNG_TEST_GUARD, kill


class TestAdmission:
    async def test_initiator_exit_rotation_and_removal_preserve_survivor(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            admitted(tmp_path) as server,
            role(tmp_path, "survive") as b,
        ):
            await b.expect(admission.READY)
            async with role(tmp_path, "initiate") as first:
                await first.expect(admission.CHOICE)
                await b.expect(admission.EXITED)
                await first.answer("exit")
                await first.finished()

            await assert_refused_logins(server, 0, "unknown", *HOSTS)
            survivor = await wait_for_violations(server, 0, *HOSTS[::-1])
            await wait_for_violations(server, 0, *HOSTS)
            start = server.log.mark()
            await b.answer()
            await b.expect(admission.RESTART)
            async with role(tmp_path, "initiate") as a:
                await a.expect(admission.CHOICE)
                await b.expect(admission.ROTATED)
                await a.answer("stay")
                await a.expect(admission.ROTATE)
                original = await wait_for_violations(server, start, *HOSTS)
                assert (
                    await wait_for_violations(server, start, *HOSTS[::-1]) == survivor
                )

                credentials(tmp_path, rotate=True)
                render(tmp_path)
                rotation = server.log.mark()
                assert await reload_users(server, tmp_path / BOTH)
                await a.expect(admission.RESUME)
                await assert_refused_logins(server, rotation, HOSTS[0])
                assert retired(server, rotation, original, removed=False)
                assert not retired(server, rotation, survivor, removed=False)

                start = server.log.mark()
                await b.answer()
                await b.expect(admission.REPLACED)
                await a.answer()
                await a.expect(admission.REVOKE)
                await b.expect(admission.REVOKED)
                await assert_refused_logins(server, start, *HOSTS)
                replacement = await wait_for_violations(server, start, *HOSTS)
                assert replacement != original
                assert (
                    await wait_for_violations(server, start, *HOSTS[::-1]) == survivor
                )

                removal = server.log.mark()
                assert await reload_users(server, tmp_path / SURVIVOR)
                await a.expect(admission.REMOVED)
                await a.finished()
                await assert_refused_logins(server, removal, HOSTS[0])
                assert retired(server, removal, replacement, removed=True)
                assert not retired(server, removal, original, removed=True)

            await b.answer()
            await b.expect(admission.CONTINUITY)
            await b.finished()
            assert await wait_for_violations(server, removal, *HOSTS[::-1]) == survivor

    async def test_rejected_reload_leaves_the_original_login_active(
        self, tmp_path: Path
    ) -> None:
        async with admitted(tmp_path) as server:
            bad = tmp_path / "invalid.conf"
            bad.write_text("authorization {")
            assert not await reload_users(server, bad)
            url, password, tls = direct_endpoint(
                f"{HOST}:{server.port}", tmp_path / "hub.pem", tmp_path / HOSTS[0]
            )
            async with connect(
                url, user=HOSTS[0], password=password, tls=tls, reconnect=False
            ) as client:
                await client.flush()

    async def test_loss_of_survivor_fails_an_incomplete_run(
        self, tmp_path: Path
    ) -> None:
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            admitted(tmp_path) as server,
            role(tmp_path, "survive") as b,
        ):
            await b.expect(admission.READY)
            kill(server.pid)
            await server.wait_exited()
            assert await b.process.wait() != 0
            assert (
                b.process.stdout
                and (await b.process.stdout.read()).strip()
                == b"Admission incomplete (connection lost)"
            )

    async def test_network_loss_cannot_retire_a_valid_login(
        self, tmp_path: Path
    ) -> None:
        relay = BrokerRelay()
        async with (
            asyncio.timeout(HUNG_TEST_GUARD),
            admitted(tmp_path) as server,
            relay.forward(server.port) as port,
        ):
            name, peer = HOSTS
            host = admission.Host(
                name, f"{HOST}:{port}", tmp_path / "hub.pem", tmp_path / name
            )
            with pytest.raises(NotRevoked, match=name):
                async with admission.online(host, peer) as active:
                    active.retiring = True
                    await relay.drop_next()

    @pytest.mark.parametrize(
        ("hostname", "authority"),
        [(HOST, "unrelated"), ("localhost", "trusted")],
        ids=["wrong-ca", "wrong-name"],
    )
    async def test_certificate_failure_prevents_login(
        self, tmp_path: Path, hostname: str, authority: str
    ) -> None:
        other = tmp_path / "other"
        other.mkdir()
        unrelated, _ = certificate(other)
        async with admitted(tmp_path) as server:
            trusted = tmp_path / "hub.pem"
            ca = {"trusted": trusted, "unrelated": unrelated}[authority]
            url, password, tls = direct_endpoint(
                f"{hostname}:{server.port}", ca, tmp_path / HOSTS[0]
            )
            with pytest.raises(
                (ConnectionFailed, ssl.SSLCertVerificationError)
            ) as failure:
                async with connect(
                    url, user=HOSTS[0], password=password, tls=tls, reconnect=False
                ):
                    pytest.fail("unexpected login")
            assert isinstance(
                failure.value.__cause__ or failure.value,
                ssl.SSLCertVerificationError,
            )
            url, password, tls = direct_endpoint(
                f"{HOST}:{server.port}", trusted, tmp_path / HOSTS[0]
            )
            async with connect(
                url, user=HOSTS[0], password=password, tls=tls, reconnect=False
            ) as client:
                await client.flush()

    async def test_plaintext_peer_receives_no_connect(self, tmp_path: Path) -> None:
        credentials(tmp_path)
        ca, _ = certificate(tmp_path)
        async with asyncio.timeout(HUNG_TEST_GUARD), rejecting_peer() as peer:
            url, password, tls = direct_endpoint(
                f"{HOST}:{peer.port}", ca, tmp_path / HOSTS[0]
            )
            with pytest.raises(ConnectionFailed):
                await confirm_refused(url, HOSTS[0], password, tls=tls)
            await peer.closed.wait()
            assert not peer.command

    @pytest.mark.parametrize("bad", ["", "plaintext", "$2a$11$malformed"])
    def test_invalid_verifier_cannot_replace_staged_users(
        self, tmp_path: Path, bad: str
    ) -> None:
        credentials(tmp_path)
        render(tmp_path)
        both = tmp_path / BOTH
        before = both.read_bytes()
        verifier = tmp_path / f"{HOSTS[0]}.bcrypt"
        verifier.write_text(bad)
        with pytest.raises(ValueError):
            render(tmp_path)
        assert both.read_bytes() == before
        assert not both.stat().st_mode & 0o077

    def test_identical_verifiers_are_rejected(self, tmp_path: Path) -> None:
        credentials(tmp_path)
        a, b = HOSTS
        (tmp_path / f"{b}.bcrypt").write_bytes((tmp_path / f"{a}.bcrypt").read_bytes())
        with pytest.raises(ValueError):
            render(tmp_path)
        assert not (tmp_path / BOTH).exists()
