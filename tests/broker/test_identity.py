"""Require a previously provisioned mesh identity on persistent reopen."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from tachles.broker.errors import ServerStartError
from tachles.broker.ownership import (
    ACTIVE,
    IDENTITY,
    ISSUED,
    RETIRED,
    activate_generation,
    active_identity,
    initialize_identity,
    issue_identity,
    mesh_identity,
    retire_identity,
)


class TestIdentity:
    def test_missing_directory_never_infers_first_use(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        with pytest.raises(ServerStartError):
            mesh_identity(store)
        assert not store.exists()

    def test_initialize_records_the_mesh_identity(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        mesh = initialize_identity(store)
        assert mesh_identity(store) == mesh

    def test_duplicate_initialize_is_rejected(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        initialize_identity(store)
        with pytest.raises(FileExistsError):
            initialize_identity(store)

    def test_removed_identity_file_never_infers_first_use(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        initialize_identity(store)
        (store / IDENTITY).unlink()
        with pytest.raises(ServerStartError):
            mesh_identity(store)

    def test_removed_directory_never_infers_first_use(self, tmp_path: Path) -> None:
        store = tmp_path / "broker"
        initialize_identity(store)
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

    def test_interrupted_retirement_finishes_after_the_retired_record(
        self, tmp_path: Path
    ) -> None:
        store = tmp_path / "broker"
        first = initialize_identity(store)
        activate_generation(store)
        (store / RETIRED).write_bytes(first.bytes)
        with pytest.raises(ServerStartError):
            mesh_identity(store)
        with pytest.raises(ServerStartError):
            issue_identity(store)
        assert retire_identity(store) == first
        second = issue_identity(store)
        assert second != first
        assert activate_generation(store) == second
        assert active_identity(store) == second

    def test_interrupted_retirement_does_not_block_the_next_activation(
        self, tmp_path: Path
    ) -> None:
        store = tmp_path / "broker"
        first = initialize_identity(store)
        activate_generation(store)
        (store / RETIRED).write_bytes(first.bytes)
        (store / IDENTITY).unlink()
        second = issue_identity(store)
        assert second != first
        assert not (store / ACTIVE).exists()
        assert activate_generation(store) == second
        assert active_identity(store) == second

    def test_recovered_replacement_issue_can_activate_after_interrupted_retirement(
        self, tmp_path: Path
    ) -> None:
        store = tmp_path / "broker"
        first = initialize_identity(store)
        activate_generation(store)
        (store / RETIRED).write_bytes(first.bytes)
        (store / IDENTITY).unlink()
        second = uuid4()
        with (store / ISSUED).open("ab") as issued:
            issued.write(second.bytes)
        recovered = issue_identity(store)
        assert recovered == second
        assert activate_generation(store) == second
        assert active_identity(store) == second

    def test_retry_after_replacement_identity_write_can_activate(
        self, tmp_path: Path
    ) -> None:
        store = tmp_path / "broker"
        first = initialize_identity(store)
        activate_generation(store)
        (store / RETIRED).write_bytes(first.bytes)
        (store / IDENTITY).unlink()
        second = issue_identity(store)
        (store / ACTIVE).write_bytes(first.bytes)
        with pytest.raises(ServerStartError, match="already issued"):
            issue_identity(store)
        assert activate_generation(store) == second
        assert active_identity(store) == second
