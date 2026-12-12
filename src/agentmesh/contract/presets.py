"""Build common conversation rules."""

from __future__ import annotations

from agentmesh.contract.conversation import Conversation, Role


def notification() -> Conversation:
    return Conversation(name="notification", start="notice", rules={}, end=("notice",))


def request_reply() -> Conversation:
    return Conversation(
        name="request_reply",
        start="request",
        rules={"request": {"responder": ("result",)}},
        end=("result",),
    )


def review(max_revisions: int = 2) -> Conversation:
    return Conversation(
        name="review",
        start="request",
        rules={
            "request": {"responder": ("result",)},
            "result": {"requester": ("accept", "revision")},
            "revision": {"responder": ("result",)},
        },
        end=("accept",),
        limits={"revision": max_revisions},
    )


def collaboration(max_questions: int = 2, max_updates: int = 3) -> Conversation:
    work: dict[Role, tuple[str, ...]] = {"responder": ("question", "update", "result")}
    return Conversation(
        name="collaboration",
        start="request",
        rules={
            "request": work,
            "update": work,
            "answer": work,
            "question": {"requester": ("answer",)},
        },
        end=("result",),
        limits={"question": max_questions, "update": max_updates},
    )
