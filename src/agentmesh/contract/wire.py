"""What every wire shape shares: the base model, its encoding, and its policy.

Wire shapes are JSON in UTF-8, written compactly on one line. Decoding reads
untrusted bytes, so it is total: whatever is wrong, it raises `ProtocolError`.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    ValidationInfo,
    model_validator,
)
from pydantic.config import ExtraValues
from pydantic_settings import BaseSettings, SettingsConfigDict

from agentmesh.contract.errors import ProtocolError

# The largest integer every JSON reader holds exactly.
MAX_COUNT = 2**53 - 1

Count = Annotated[int, Field(ge=0, le=MAX_COUNT)]


class UnknownFields(StrEnum):
    """What a decoder does with a field its model does not define."""

    REJECT = "reject"
    IGNORE = "ignore"


_EXTRA: dict[UnknownFields, ExtraValues] = {
    UnknownFields.REJECT: "forbid",
    UnknownFields.IGNORE: "ignore",
}


class WireSettings(BaseSettings):
    """The wire settings a process reads from its environment at startup."""

    model_config = SettingsConfigDict(
        extra="ignore", case_sensitive=False, env_ignore_empty=True, frozen=True
    )

    agentmesh_wire_unknown_fields: UnknownFields = UnknownFields.REJECT


class WireModel(BaseModel):
    """The base of every wire shape: strict, closed, and immutable."""

    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        frozen=True,
        allow_inf_nan=False,
        hide_input_in_errors=True,
        json_schema_serialization_defaults_required=True,
    )

    # Defaults are for building a model in Python. On the wire every field is
    # required, and Pydantic has no setting for that.
    @model_validator(mode="before")
    @classmethod
    def _every_field_present(cls, data: Any, info: ValidationInfo) -> Any:
        if info.mode == "json" and isinstance(data, dict):
            missing = [name for name in cls.model_fields if name not in data]
            if missing:
                raise ValueError(f"missing fields: {', '.join(missing)}")
        return data


def exactly(number: int) -> Any:
    """Return a field that holds the whole number `number` and nothing else."""
    # Not `Literal[number]`: in strict mode it accepts `true` and `1.0`.
    return Field(
        default=number, ge=number, le=number, json_schema_extra={"const": number}
    )


def encode(model: WireModel, limit: int) -> bytes:
    """Write `model` as compact UTF-8 JSON of at most `limit` bytes."""
    try:
        data = model.model_dump_json().encode()
    except ValueError as error:
        raise ProtocolError(f"cannot encode {type(model).__name__}: {error}") from error
    _within(limit, data)
    return data


def decode[T](
    adapter: TypeAdapter[T], data: bytes, limit: int, unknown_fields: UnknownFields
) -> T:
    """Read `data`, at most `limit` bytes, as the type `adapter` validates."""
    _within(limit, data)
    try:
        return adapter.validate_json(data, extra=_EXTRA[unknown_fields])
    except ValueError as error:
        raise ProtocolError(str(error)) from error


def _within(limit: int, data: bytes) -> None:
    if len(data) > limit:
        raise ProtocolError(f"{len(data)} bytes is over the limit of {limit}")
