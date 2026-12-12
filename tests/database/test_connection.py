"""Dispose of owned database pools when the application scope exits."""

from __future__ import annotations

import pytest
from sqlalchemy import URL

from agentmesh.database.connection import open_engine


class TestDatabaseConnection:
    def test_disposes_owned_pool_after_an_exception(self, journal_url: URL) -> None:
        with (
            pytest.raises(RuntimeError, match="supervisor failed"),
            open_engine(journal_url) as engine,
        ):
            pool = engine.pool
            with engine.connect():
                pass
            raise RuntimeError("supervisor failed")

        assert engine.pool is not pool
