"""Require a previously provisioned mesh identity on persistent reopen."""

from __future__ import annotations

from pathlib import Path

import pytest

from tachles.broker.errors import ServerStartError
from tachles.broker.ownership import (
    IDENTITY,
    activate_generation,
    active_identity,
    initialize_identity,
    issue_identity,
    mesh_identity,
    retire_identity,
)


class TestIdentity:
    def test_missing_identity_never_infers_first_use(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        with pytest.raises(ServerStartError):
            mesh_identity(store)
        assert not store.exists()
        mesh = initialize_identity(store)
        assert mesh_identity(store) == mesh
        with pytest.raises(FileExistsError):
            initialize_identity(store)
        (store / IDENTITY).unlink()
        with pytest.raises(ServerStartError):
            mesh_identity(store)
        for path in store.iterdir():
            path.unlink()
        store.rmdir()
        with pytest.raises(ServerStartError):
            mesh_identity(store)
        assert not store.exists()

    def test_invalid_identity_never_starts_the_broker(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        store.mkdir()
        (store / IDENTITY).write_bytes(b"not-a-uuid")
        with pytest.raises(ServerStartError):
            mesh_identity(store)

    def test_reopening_requires_an_activated_generation(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        mesh = initialize_identity(store)
        with pytest.raises(ServerStartError):
            active_identity(store)
        assert activate_generation(store) == mesh
        assert active_identity(store) == mesh

    def test_retired_identity_cannot_become_current_again(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        first = initialize_identity(store)
        activate_generation(store)
        assert retire_identity(store) == first
        with pytest.raises(ServerStartError):
            mesh_identity(store)
        second = issue_identity(store)
        assert second != first
        (store / IDENTITY).write_bytes(first.bytes)
        with pytest.raises(ServerStartError):
            mesh_identity(store)
        (store / IDENTITY).write_bytes(second.bytes)
        assert mesh_identity(store) == second
        with pytest.raises(ServerStartError):
            issue_identity(store)

    def test_interrupted_issue_recovers_the_same_identity(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        mesh = initialize_identity(store)
        (store / IDENTITY).unlink()
        assert issue_identity(store) == mesh
        assert mesh_identity(store) == mesh
