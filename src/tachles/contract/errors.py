"""Errors raised by the contract rules."""

from __future__ import annotations


class ContractError(ValueError):
    """A name, entry, or target that the contract rules do not accept."""


class SendRefused(Exception):
    """A well-formed send target that no `can_talk_to` pattern allows."""


class ProtocolError(ValueError):
    """An envelope or a frame that breaks a wire rule, or cannot be encoded."""
