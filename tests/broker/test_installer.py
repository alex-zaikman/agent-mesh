"""Only verified executables become visible in the managed cache."""

import asyncio
import os
import tarfile
from pathlib import Path

import pytest

from agentmesh.broker.installer import BINARY_NAME, install, unpack
from tests.toolkit.installation import kill_writer, packed, pin, release_peer

BINARY = b"#!/bin/sh\n"


async def test_concurrent_repair_and_offline_reuse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / BINARY_NAME
    path.write_bytes(b"bad")
    path.chmod(0o700)
    archive = packed(BINARY)
    pin(monkeypatch, archive, BINARY)
    async with release_peer(archive) as releases:
        await asyncio.gather(
            *(asyncio.to_thread(install, path, releases=releases) for _ in range(2))
        )
    install(path, releases=releases)
    assert (list(tmp_path.iterdir()), path.read_bytes(), os.access(path, os.X_OK)) == (
        [path],
        BINARY,
        True,
    )


@pytest.mark.parametrize(
    ("archive", "expected"),
    [
        (packed(BINARY, name="wrong"), "regular"),
        (packed(BINARY, kind=tarfile.SYMTYPE), "regular"),
        (packed(b"other"), "binary checksum"),
    ],
)
def test_invalid_member(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, archive: bytes, expected: str
) -> None:
    checks = pin(monkeypatch, archive, BINARY)
    with pytest.raises(ValueError, match=expected):
        unpack(archive, checks, tmp_path / BINARY_NAME)
    assert list(tmp_path.iterdir()) == []


async def test_failed_download(tmp_path: Path) -> None:
    async with release_peer(b"", 503) as releases:
        with pytest.raises(RuntimeError, match="download failed"):
            await asyncio.to_thread(install, tmp_path / BINARY_NAME, releases=releases)
    assert list(tmp_path.iterdir()) == []


def test_truncated_archive(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    archive = packed(BINARY)
    checks = pin(monkeypatch, archive, BINARY)
    with pytest.raises(ValueError, match="archive checksum"):
        unpack(archive[:-1], checks, tmp_path / BINARY_NAME)
    assert list(tmp_path.iterdir()) == []


def test_unsupported_target(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("platform.machine", lambda: "unknown")
    with pytest.raises(RuntimeError, match="no pinned"):
        install(tmp_path / BINARY_NAME)


def test_symlink_replaced_without_touching_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    external = tmp_path / "external"
    external.write_bytes(b"owned")
    path = tmp_path / BINARY_NAME
    path.symlink_to(external)
    archive = packed(BINARY)
    unpack(archive, pin(monkeypatch, archive, BINARY), path)
    assert (external.read_bytes(), path.is_symlink(), path.read_bytes()) == (
        b"owned",
        False,
        BINARY,
    )


@pytest.mark.parametrize(("stage", "visible"), [("before", False), ("after", True)])
async def test_killed_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str, visible: bool
) -> None:
    path = tmp_path / BINARY_NAME
    kill_writer(path, stage, BINARY)
    assert path.exists() is visible
    archive = packed(BINARY)
    pin(monkeypatch, archive, BINARY)
    async with release_peer(archive) as releases:
        await asyncio.to_thread(install, path, releases=releases)
    assert path.read_bytes() == BINARY
