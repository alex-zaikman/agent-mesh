"""A server configuration accepts only values the broker can run."""

from __future__ import annotations

import math
from pathlib import Path

import pytest
from pydantic import ValidationError

from agentmesh.broker.server import ServerConfig
from tests.toolkit.checks import failed_fields
from tests.toolkit.servers import pinned


class TestServerConfig:
    def test_missing_executable_fails_creation_naming_the_field(self) -> None:
        with pytest.raises(ValidationError) as error:
            ServerConfig()

        assert failed_fields(error.value) == {"executable"}

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            pytest.param("executable", "nats-server", id="executable-text"),
            pytest.param("port", 0, id="port-0"),
            pytest.param("port", -1, id="port-negative"),
            pytest.param("port", 65536, id="port-65536"),
            pytest.param("port", True, id="port-true"),
            pytest.param("port", "4222", id="port-text"),
            pytest.param("store_dir", Path("store"), id="store-without-jetstream"),
            pytest.param("ready_timeout", -1.0, id="ready-timeout-negative"),
            pytest.param("ready_timeout", math.inf, id="ready-timeout-infinite"),
            pytest.param("ready_timeout", math.nan, id="ready-timeout-nan"),
            pytest.param("stop_timeout", -1.0, id="stop-timeout-negative"),
            pytest.param("stop_timeout", math.inf, id="stop-timeout-infinite"),
            pytest.param("stop_timeout", math.nan, id="stop-timeout-nan"),
            pytest.param("jetstreem", True, id="unknown-field"),
        ],
    )
    def test_invalid_value_fails_creation_naming_the_field(
        self, field: str, value: object
    ) -> None:
        with pytest.raises(ValidationError) as error:
            pinned(**{field: value})

        assert failed_fields(error.value) == {field}

    @pytest.mark.parametrize("port", [1, 65535])
    def test_port_at_either_end_of_the_range_is_accepted(self, port: int) -> None:
        assert pinned(port=port).port == port
