"""The pinned binary is installed only from an archive that matches its checksum."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest

from tests.toolkit.binary import BINARY_NAME, packed, unpack

BINARY = b"#!/bin/sh\n"


class TestPinnedBinary:
    def test_matching_archive_is_installed_and_executable(self, tmp_path: Path) -> None:
        archive = packed(BINARY)
        destination = tmp_path / "tools" / BINARY_NAME

        unpack(archive, hashlib.sha256(archive).hexdigest(), destination)

        assert (destination.read_bytes(), os.access(destination, os.X_OK)) == (
            BINARY,
            True,
        )

    def test_mismatched_archive_is_refused_and_nothing_is_written(
        self, tmp_path: Path
    ) -> None:
        archive = packed(BINARY)
        other = hashlib.sha256(packed(BINARY + b"#")).hexdigest()

        with pytest.raises(ValueError, match="checksum"):
            unpack(archive, other, tmp_path / "tools" / BINARY_NAME)

        assert list(tmp_path.iterdir()) == []
