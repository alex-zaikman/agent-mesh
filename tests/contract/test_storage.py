"""Validate declarations and strict frame boundaries before dispatch."""

from __future__ import annotations

from uuid import uuid4

import pytest
from pydantic import ValidationError

from agentmesh.contract.errors import ContractError
from agentmesh.contract.files import Key, Put, StateRequest
from agentmesh.contract.protocol import decode_request, encode_frame
from agentmesh.contract.spawn import SpawnContract
from agentmesh.contract.storage import Access, Op, StateGrant


@pytest.mark.parametrize("key", ["*", "a.b", "a.>", "$JS", "x\n", "a" * 129])
def test_no_subject_patterns(key: str) -> None:
    with pytest.raises(ValidationError):
        Key(bucket="data", key=key)


@pytest.mark.parametrize("rights", [[], [Access.WATCH], [Access.LEASE, Access.READ]])
def test_incompatible_rights(rights: list[Access]) -> None:
    with pytest.raises(ContractError):
        StateGrant("data", frozenset(rights))


def test_duplicate_grants_rejected() -> None:
    grant = StateGrant("data", frozenset({Access.READ}))
    with pytest.raises(ContractError):
        SpawnContract("peer", state=(grant, grant))


def test_revision_preserves_unsigned_stream_precision() -> None:
    frame = StateRequest(
        id=1,
        correlation_id=uuid4(),
        operation_id=uuid4(),
        op=Op.PUT,
        arguments=Put(bucket="data", key="k", expected=str(2**63 + 1), data=""),
    )
    assert decode_request(encode_frame(frame)) == frame


@pytest.mark.parametrize("data", ["QQ", "QQ===", "QR==", "!", "雪"])
def test_noncanonical_bytes_rejected(data: str) -> None:
    with pytest.raises(ValidationError):
        Put(bucket="data", key="k", data=data)


def test_revision_rejects_unsigned_overflow() -> None:
    with pytest.raises(ValidationError):
        Put(bucket="data", key="k", expected=str(1 << 64), data="")
