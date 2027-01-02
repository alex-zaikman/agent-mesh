"""Require a previously provisioned mesh identity on persistent reopen."""

from __future__ import annotations

from pathlib import Path

import pytest

from tachles.broker.errors import ServerStartError
from tachles.broker.ownership import IDENTITY, initialize_identity, mesh_identity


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
