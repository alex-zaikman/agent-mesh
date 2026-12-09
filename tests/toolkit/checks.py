"""Readable views of a wire message's validity, for assertions."""

from __future__ import annotations

from jsonschema import Draft202012Validator, FormatChecker
from pydantic import ValidationError

from agentmesh.contract.protocol import wire_schema


def failed_fields(error: ValidationError) -> set[str]:
    """Return the top-level fields that `error` reports."""
    return {str(detail["loc"][0]) for detail in error.errors()}


def failure_types(error: ValidationError) -> list[str]:
    """Return the kind of each failure in `error`, such as `frozen_instance`."""
    return [detail["type"] for detail in error.errors()]


def wire_validator(definition: str) -> Draft202012Validator:
    """Return a JSON Schema validator for one definition of the wire schema."""
    schema = {**wire_schema(), "$ref": f"#/$defs/{definition}"}
    return Draft202012Validator(schema, format_checker=FormatChecker())
